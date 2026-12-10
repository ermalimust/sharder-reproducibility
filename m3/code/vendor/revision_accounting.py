"""Deterministic end-to-end wire accounting for the FGCS revision.

This artifact is an analytical byte and verification-operation model. It does
not read emulator traces and must not be described as measured network traffic.

Accounting boundary
-------------------
* 2PC: signed prepare, vote, commit, and acknowledgement messages.
* Relay: signed submit, forward, and acknowledgement messages.
* COE and Sharder: one signed coordination-record ingress per ordered record,
  a matched Tendermint-style lower-chain finality service, and one batched
  finalized-output bundle delivered to a logical consumer gateway.
* Sharder additionally includes one signed proof request and one signed proof
  response carrying a Merkle path for every completed cross-shard record.

The lower-chain service accounts for one successful consensus round as

    C_TM = (n - 1)|B| + 2 n (n - 1)b_vote + (n - 1)|FC_h|,

where |B| contains the signed lower-chain header plus all ordered records,
including one compact source-checkpoint/availability threshold attestation per
record, normalized to a parameterized 64-byte aggregate encoding, and
|FC_h| contains a bitmap and 2f+1 ordinary signatures. The calculation uses
logical unicast-equivalent bytes: a broadcast of x bytes to k recipients costs
k*x bytes. Gossip retransmission, TCP/IP framing, failed rounds, storage I/O,
and measured CPU time are outside the default boundary.

The opt-in normalized DES imports a separate ``NormalizedWireSchema`` from this
module.  That schema uses an explicit 11-of-16 Ed25519 signature list (822-byte
signed source record) and does not reuse the legacy 64-byte aggregate encoding
described above.  Keeping the two named schemas separate preserves old artifact
outputs while preventing the equal-budget comparison from silently assuming an
aggregate-signature/DKG construction.

Outputs
-------
* one tidy CSV with one row per system and batch size;
* one JSON metadata file containing the complete schema and formulas;
* one publication figure in PNG, SVG, and PDF.

Example
-------
    python scripts/revision_accounting.py
    python scripts/revision_accounting.py --n 16 --f 5 --merkle-depth 20
    python scripts/revision_accounting.py --schema-json custom_wire_schema.json
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import hmac
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, fields, replace
from datetime import datetime
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT_DIR = REPO_ROOT / "results" / "revision_accounting"
DEFAULT_BATCH_SIZES = (1, 4, 16, 32, 64)
SYSTEM_ORDER = ("2pc", "relay", "coe", "sharder")

ACCOUNTING_TYPE = "deterministic analytical wire accounting"
BOUNDARY_LABEL = "logical-unicast-equivalent, one successful BFT round"

# Exact domain separators for the normalized fixed-depth sparse burn-output
# tree and request/response binding.  Each fixed ASCII domain is a complete,
# versioned prefix; domain bytes are not placed on the wire.
SOURCE_BURN_EMPTY_LEAF_DOMAIN = b"sharder/source-burn/empty-leaf/v1"
SOURCE_BURN_OUTPUT_LEAF_DOMAIN = b"sharder/source-burn/output-leaf/v1"
SOURCE_BURN_INTERNAL_NODE_DOMAIN = b"sharder/source-burn/internal-node/v1"
PROOF_REQUEST_ID_DOMAIN = b"sharder/proof-request-id/v1"
RECEIVER_ID_DOMAIN = b"sharder/receiver-id/v1"
CLAIM_KEY_DOMAIN = b"sharder/claim-key/v1"


@dataclass(frozen=True)
class WireSizeSchema:
    """Configurable byte sizes for fields used in the analytical messages."""

    message_header_bytes: int = 16
    signature_bytes: int = 64
    hash_bytes: int = 32
    public_key_bytes: int = 32
    vrf_proof_bytes: int = 80
    validator_id_bytes: int = 2
    shard_id_bytes: int = 4
    tx_id_bytes: int = 16
    amount_bytes: int = 8
    nonce_bytes: int = 8
    epoch_bytes: int = 8
    upper_height_bytes: int = 8
    lower_height_bytes: int = 8
    global_version_bytes: int = 8
    round_bytes: int = 4
    timestamp_bytes: int = 8
    message_type_bytes: int = 1
    status_bytes: int = 1
    lower_header_extra_bytes: int = 16
    proof_request_fixed_bytes: int = 24
    proof_response_fixed_bytes: int = 48


@dataclass(frozen=True)
class NormalizedWireSchema:
    """Concrete, parameterized wire schema for the normalized DES.

    Defaults use a fixed ``n=n_s=16, f=5, q=11`` committee and explicit
    RFC-8032-sized Ed25519 signature lists.  The source core explicitly binds
    the burn-output Merkle root and includes a 32-byte
    previous-certified-checkpoint hash, so a source record is
    ``(84 + 32) + 2 + 11*64 = 822`` bytes and the lower finality certificate is
    ``2 + 11*64 = 706`` bytes.  This avoids silently assuming an unnamed
    64-byte aggregate-signature or DKG scheme.
    """

    committee_validators: int = 16
    f_byzantine: int = 5
    source_attesters: int = 16
    source_epoch_bytes: int = 8
    source_shard_id_bytes: int = 4
    source_scheduled_height_bytes: int = 8
    previous_certified_checkpoint_hash_bytes: int = 32
    source_block_hash_bytes: int = 32
    source_burn_output_merkle_root_bytes: int = 32
    # Although the locator fields are each encoded in four bytes, the canonical
    # sparse-tree layout admits only t<2^16 and j<2^4.  The remaining high bits
    # of either wire integer must therefore be zero.
    source_tx_index_bound_bits: int = 16
    source_output_index_bound_bits: int = 4
    signer_bitmap_bytes: int = 2
    signature_bytes: int = 64
    message_header_bytes: int = 16
    lower_header_epoch_bytes: int = 8
    lower_header_height_bytes: int = 8
    lower_header_round_bytes: int = 4
    lower_header_parent_hash_bytes: int = 32
    lower_header_validator_set_root_bytes: int = 32
    lower_header_seed_bytes: int = 32
    lower_header_proposer_public_key_bytes: int = 32
    lower_header_timestamp_bytes: int = 8
    lower_header_vrf_proof_bytes: int = 80
    lower_header_proposer_signature_bytes: int = 64
    # The lower header commits the complete ordered typed-record list (ordinary
    # source checkpoints plus epoch-control records), not only source records.
    lower_header_ordered_records_root_bytes: int = 32
    lower_header_record_count_bytes: int = 4
    lower_header_start_global_version_bytes: int = 8
    source_vote_domain_and_type_bytes: int = 2
    source_vote_shard_bytes: int = 4
    source_vote_height_bytes: int = 8
    source_vote_signer_seat_bytes: int = 4
    source_vote_core_hash_bytes: int = 32
    lower_vote_domain_bytes: int = 8
    lower_vote_type_bytes: int = 1
    lower_vote_epoch_bytes: int = 8
    lower_vote_height_bytes: int = 8
    lower_vote_round_bytes: int = 4
    lower_vote_proposal_hash_bytes: int = 32
    lower_vote_signer_seat_bytes: int = 2
    output_source_shard_bytes: int = 4
    output_destination_shard_bytes: int = 4
    output_tx_id_bytes: int = 32
    output_index_bytes: int = 4
    output_receiver_bytes: int = 32
    output_amount_bytes: int = 8
    application_nonce_bytes: int = 8
    global_version_bytes: int = 8
    message_status_bytes: int = 1
    relay_routing_id_bytes: int = 4
    proof_request_source_checkpoint_height_bytes: int = 8
    proof_request_source_tx_index_bytes: int = 4
    proof_request_claim_key_bytes: int = 32
    proof_response_request_id_bytes: int = 16
    proof_response_schema_version_bytes: int = 4
    proof_response_status_bytes: int = 4
    proof_response_payload_length_bytes: int = 8
    proof_response_provider_id_bytes: int = 16
    bundle_output_count_bytes: int = 2
    bundle_source_tx_index_bytes: int = 4
    bundle_output_count_max: int = 64
    lower_record_index_bytes: int = 4
    lower_record_tree_capacity: int = 1024
    lower_record_merkle_depth: int = 10
    epoch_end_control_core_bytes: int = 54
    transition_payload_fixed_bytes: int = 20
    transition_payload_per_shard_bytes: int = 76
    hash_bytes: int = 32

    @property
    def quorum(self) -> int:
        return 2 * self.f_byzantine + 1

    @property
    def source_core_record_bytes(self) -> int:
        return (
            self.source_epoch_bytes
            + self.source_shard_id_bytes
            + self.source_scheduled_height_bytes
            + self.previous_certified_checkpoint_hash_bytes
            + self.source_block_hash_bytes
            + self.source_burn_output_merkle_root_bytes
        )

    @property
    def source_core_without_ancestry_bytes(self) -> int:
        return (
            self.source_epoch_bytes
            + self.source_shard_id_bytes
            + self.source_scheduled_height_bytes
            + self.source_block_hash_bytes
            + self.source_burn_output_merkle_root_bytes
        )

    @property
    def source_tx_index_limit(self) -> int:
        return 1 << self.source_tx_index_bound_bits

    @property
    def source_outputs_per_transaction(self) -> int:
        return 1 << self.source_output_index_bound_bits

    @property
    def source_burn_output_merkle_depth(self) -> int:
        return self.source_tx_index_bound_bits + self.source_output_index_bound_bits

    @property
    def source_burn_output_tree_capacity(self) -> int:
        return 1 << self.source_burn_output_merkle_depth

    @property
    def source_burn_output_path_bytes(self) -> int:
        return self.source_burn_output_merkle_depth * self.hash_bytes

    @property
    def signed_source_record_bytes(self) -> int:
        return (
            self.source_core_record_bytes
            + self.signer_bitmap_bytes
            + self.quorum * self.signature_bytes
        )

    @property
    def source_candidate_message_bytes(self) -> int:
        """Authenticated source-checkpoint candidate sent to each attester."""

        return (
            self.message_header_bytes
            + self.source_core_record_bytes
            + self.signature_bytes
        )

    @property
    def lower_finality_certificate_bytes(self) -> int:
        return self.signer_bitmap_bytes + self.quorum * self.signature_bytes

    @property
    def vote_bytes(self) -> int:
        return self.lower_vote_fixed_without_signature_bytes + self.signature_bytes

    @property
    def lower_vote_fixed_without_signature_bytes(self) -> int:
        return (
            self.lower_vote_domain_bytes
            + self.lower_vote_type_bytes
            + self.lower_vote_epoch_bytes
            + self.lower_vote_height_bytes
            + self.lower_vote_round_bytes
            + self.lower_vote_proposal_hash_bytes
            + self.lower_vote_signer_seat_bytes
        )

    @property
    def lower_header_bytes(self) -> int:
        return (
            self.lower_header_epoch_bytes
            + self.lower_header_height_bytes
            + self.lower_header_round_bytes
            + self.lower_header_parent_hash_bytes
            + self.lower_header_validator_set_root_bytes
            + self.lower_header_seed_bytes
            + self.lower_header_proposer_public_key_bytes
            + self.lower_header_timestamp_bytes
            + self.lower_header_vrf_proof_bytes
            + self.lower_header_proposer_signature_bytes
            + self.lower_header_ordered_records_root_bytes
            + self.lower_header_record_count_bytes
            + self.lower_header_start_global_version_bytes
        )

    @property
    def epoch_end_control_record_bytes(self) -> int:
        """Certified epoch-end control record, outside the steady-state DES."""

        return self.epoch_end_control_core_bytes + self.lower_finality_certificate_bytes

    def transition_payload_bytes(self, shard_count: int) -> int:
        """Epoch-transition payload, reported analytically but not injected."""

        if shard_count <= 0:
            raise ValueError("shard_count must be positive")
        return (
            self.transition_payload_fixed_bytes
            + shard_count * self.transition_payload_per_shard_bytes
        )

    @property
    def output_payload_bytes(self) -> int:
        return (
            self.output_source_shard_bytes
            + self.output_destination_shard_bytes
            + self.output_tx_id_bytes
            + self.output_index_bytes
            + self.output_receiver_bytes
            + self.output_amount_bytes
        )

    @property
    def output_index_offset_bytes(self) -> int:
        return (
            self.output_source_shard_bytes
            + self.output_destination_shard_bytes
            + self.output_tx_id_bytes
        )

    @property
    def source_burn_output_root_offset_bytes(self) -> int:
        return (
            self.source_epoch_bytes
            + self.source_shard_id_bytes
            + self.source_scheduled_height_bytes
            + self.previous_certified_checkpoint_hash_bytes
            + self.source_block_hash_bytes
        )

    @property
    def application_transfer_payload_bytes(self) -> int:
        return self.output_payload_bytes + self.application_nonce_bytes

    @property
    def two_pc_prepare_bytes(self) -> int:
        return (
            self.message_header_bytes
            + self.application_transfer_payload_bytes
            + self.hash_bytes
            + self.signature_bytes
        )

    @property
    def two_pc_vote_bytes(self) -> int:
        return (
            self.message_header_bytes
            + self.output_tx_id_bytes
            + self.output_index_bytes
            + self.output_destination_shard_bytes
            + self.message_status_bytes
            + self.signature_bytes
        )

    @property
    def two_pc_commit_bytes(self) -> int:
        return (
            self.message_header_bytes
            + self.output_tx_id_bytes
            + self.output_index_bytes
            + self.global_version_bytes
            + self.message_status_bytes
            + self.signature_bytes
        )

    @property
    def application_ack_bytes(self) -> int:
        return (
            self.message_header_bytes
            + self.output_tx_id_bytes
            + self.output_index_bytes
            + self.message_status_bytes
            + self.signature_bytes
        )

    @property
    def relay_submit_bytes(self) -> int:
        return self.two_pc_prepare_bytes

    @property
    def relay_forward_bytes(self) -> int:
        return self.relay_submit_bytes + self.relay_routing_id_bytes

    @property
    def source_attestation_vote_bytes(self) -> int:
        """Collector-bound vote: header + signer id + core hash + signature."""

        return self.source_vote_fixed_without_signature_bytes + self.signature_bytes

    @property
    def source_vote_fixed_without_signature_bytes(self) -> int:
        return (
            self.source_vote_domain_and_type_bytes
            + self.source_vote_shard_bytes
            + self.source_vote_height_bytes
            + self.source_vote_signer_seat_bytes
            + self.source_vote_core_hash_bytes
        )

    @property
    def proof_request_fixed_bytes(self) -> int:
        return (
            self.message_header_bytes
            + self.output_source_shard_bytes
            + self.proof_request_source_checkpoint_height_bytes
            + self.proof_request_source_tx_index_bytes
            + self.output_index_bytes
            + self.proof_request_claim_key_bytes
        )

    @property
    def proof_request_signed_total_bytes(self) -> int:
        return self.proof_request_fixed_bytes + self.signature_bytes

    def bundle_source_locator_framing_bytes(
        self, physical_records: int, application_records: int
    ) -> int:
        """Nested grouping/locator bytes in one finalized full-object bundle."""

        if (
            isinstance(physical_records, bool)
            or not isinstance(physical_records, int)
            or isinstance(application_records, bool)
            or not isinstance(application_records, int)
            or physical_records < 0
            or application_records < 0
        ):
            raise ValueError("bundle record counts must be non-negative")
        return (
            physical_records * self.bundle_output_count_bytes
            + application_records * self.bundle_source_tx_index_bytes
        )

    def finalized_output_bundle_bytes(
        self, physical_records: int, application_records: int
    ) -> int:
        """One field-closed destination full-object bundle before copy fanout."""

        if (
            isinstance(physical_records, bool)
            or not isinstance(physical_records, int)
            or isinstance(application_records, bool)
            or not isinstance(application_records, int)
            or physical_records < 0
            or application_records < 0
        ):
            raise ValueError("bundle record counts must be non-negative")
        if application_records > physical_records * self.bundle_output_count_max:
            raise ValueError(
                "nested finalized bundle requires A <= 64*P output entries"
            )
        return (
            self.message_header_bytes
            + self.lower_header_bytes
            + self.lower_finality_certificate_bytes
            + physical_records
            * (
                self.signed_source_record_bytes
                + self.global_version_bytes
                + self.bundle_output_count_bytes
            )
            + application_records
            * (self.bundle_source_tx_index_bytes + self.output_payload_bytes)
        )

    @property
    def proof_response_envelope_bytes(self) -> int:
        return (
            self.message_header_bytes
            + self.proof_response_request_id_bytes
            + self.proof_response_schema_version_bytes
            + self.proof_response_status_bytes
            + self.proof_response_payload_length_bytes
            + self.proof_response_provider_id_bytes
        )

    def proof_response_layout_bytes(
        self, merkle_depth: int | None = None
    ) -> dict[str, int]:
        """Exact request-bound response layout, with no implicit path fields.

        The source transaction index and output index already occur in the
        authenticated request.  Source-path directions are derived from the
        fixed sparse-tree slot, so the response carries no source leaf count,
        source index, direction bitmap, or path-length field.
        """

        source_depth = (
            self.source_burn_output_merkle_depth
            if merkle_depth is None
            else merkle_depth
        )
        if source_depth != self.source_burn_output_merkle_depth:
            raise ValueError(
                "normalized source burn-output proofs require fixed depth "
                f"{self.source_burn_output_merkle_depth}"
            )
        return {
            "response_envelope": self.proof_response_envelope_bytes,
            "signed_source_record": self.signed_source_record_bytes,
            "lower_header": self.lower_header_bytes,
            "lower_finality_certificate": self.lower_finality_certificate_bytes,
            "lower_record_index": self.lower_record_index_bytes,
            "lower_inclusion_sibling_hashes": (
                self.lower_record_merkle_depth * self.hash_bytes
            ),
            "output_payload": self.output_payload_bytes,
            "source_output_inclusion_sibling_hashes": (
                source_depth * self.hash_bytes
            ),
            "response_signature": self.signature_bytes,
        }

    def proof_response_bytes(self, merkle_depth: int | None = None) -> int:
        """Full request-bound claim proof with no certificate-cache dependency."""

        return sum(self.proof_response_layout_bytes(merkle_depth).values())

    @property
    def retention_shared_finality_material_bytes(self) -> int:
        """Request-independent material stored once per physical source record."""

        return (
            self.signed_source_record_bytes
            + self.lower_header_bytes
            + self.lower_finality_certificate_bytes
            + self.lower_record_index_bytes
            + self.lower_record_merkle_depth * self.hash_bytes
        )

    @property
    def retention_materialization_wire_bytes_per_record_copy(self) -> int:
        """One framed lower-finality materialization delivery to one source signer."""

        return self.message_header_bytes + self.retention_shared_finality_material_bytes

    @property
    def retention_output_witness_bytes(self) -> int:
        """Already source-local output plus its reusable fixed-depth sibling path."""

        return self.output_payload_bytes + self.source_burn_output_path_bytes

    @property
    def retention_materialization_signature_verifications_per_record_copy(self) -> int:
        return self.quorum + 1 + self.quorum

    @property
    def retention_materialization_hash_verifications_per_record_copy(self) -> int:
        return self.lower_record_merkle_depth + 1


def validate_normalized_wire_schema(schema: NormalizedWireSchema) -> None:
    integer_sizes = (
        schema.committee_validators,
        schema.source_attesters,
        schema.source_epoch_bytes,
        schema.source_shard_id_bytes,
        schema.source_scheduled_height_bytes,
        schema.previous_certified_checkpoint_hash_bytes,
        schema.source_block_hash_bytes,
        schema.source_burn_output_merkle_root_bytes,
        schema.source_tx_index_bound_bits,
        schema.source_output_index_bound_bits,
        schema.signer_bitmap_bytes,
        schema.signature_bytes,
        schema.message_header_bytes,
        schema.lower_header_epoch_bytes,
        schema.lower_header_height_bytes,
        schema.lower_header_round_bytes,
        schema.lower_header_parent_hash_bytes,
        schema.lower_header_validator_set_root_bytes,
        schema.lower_header_seed_bytes,
        schema.lower_header_proposer_public_key_bytes,
        schema.lower_header_timestamp_bytes,
        schema.lower_header_vrf_proof_bytes,
        schema.lower_header_proposer_signature_bytes,
        schema.lower_header_ordered_records_root_bytes,
        schema.lower_header_record_count_bytes,
        schema.lower_header_start_global_version_bytes,
        schema.source_vote_domain_and_type_bytes,
        schema.source_vote_shard_bytes,
        schema.source_vote_height_bytes,
        schema.source_vote_signer_seat_bytes,
        schema.source_vote_core_hash_bytes,
        schema.lower_vote_domain_bytes,
        schema.lower_vote_type_bytes,
        schema.lower_vote_epoch_bytes,
        schema.lower_vote_height_bytes,
        schema.lower_vote_round_bytes,
        schema.lower_vote_proposal_hash_bytes,
        schema.lower_vote_signer_seat_bytes,
        schema.output_source_shard_bytes,
        schema.output_destination_shard_bytes,
        schema.output_tx_id_bytes,
        schema.output_index_bytes,
        schema.output_receiver_bytes,
        schema.output_amount_bytes,
        schema.application_nonce_bytes,
        schema.global_version_bytes,
        schema.message_status_bytes,
        schema.relay_routing_id_bytes,
        schema.proof_request_source_checkpoint_height_bytes,
        schema.proof_request_source_tx_index_bytes,
        schema.proof_request_claim_key_bytes,
        schema.proof_response_request_id_bytes,
        schema.proof_response_schema_version_bytes,
        schema.proof_response_status_bytes,
        schema.proof_response_payload_length_bytes,
        schema.proof_response_provider_id_bytes,
        schema.bundle_output_count_bytes,
        schema.bundle_source_tx_index_bytes,
        schema.bundle_output_count_max,
        schema.lower_record_index_bytes,
        schema.lower_record_tree_capacity,
        schema.lower_record_merkle_depth,
        schema.epoch_end_control_core_bytes,
        schema.transition_payload_fixed_bytes,
        schema.transition_payload_per_shard_bytes,
        schema.hash_bytes,
    )
    if any(value <= 0 for value in integer_sizes):
        raise ValueError("normalized wire sizes and set sizes must be positive")
    if schema.f_byzantine < 0:
        raise ValueError("normalized f_byzantine must be non-negative")
    if schema.committee_validators < 3 * schema.f_byzantine + 1:
        raise ValueError("normalized committee requires n >= 3f + 1")
    if schema.source_attesters != schema.committee_validators:
        raise ValueError(
            "the evaluated normalized schema requires the source-attester and "
            "lower-committee sets to share n and f; an unequal n_s requires an "
            "explicit source-fault/quorum schema"
        )
    if schema.signer_bitmap_bytes * 8 < max(
        schema.committee_validators, schema.source_attesters
    ):
        raise ValueError("signer bitmap is too small for the configured signer sets")
    if schema.lower_record_tree_capacity != 2 ** schema.lower_record_merkle_depth:
        raise ValueError(
            "lower record tree capacity must equal 2**lower_record_merkle_depth"
        )
    if (
        schema.source_tx_index_bound_bits,
        schema.source_output_index_bound_bits,
    ) != (16, 4):
        raise ValueError(
            "normalized source burn-output tree requires t<2^16 and j<2^4"
        )
    if schema.source_outputs_per_transaction != 16:
        raise ValueError("normalized source burn-output tree requires J_max=16")
    if schema.source_burn_output_merkle_depth != 20:
        raise ValueError("normalized source burn-output tree requires fixed depth 20")
    if schema.source_burn_output_tree_capacity != 2**20:
        raise ValueError("normalized source burn-output tree requires 2^20 slots")
    if schema.proof_request_source_tx_index_bytes * 8 < schema.source_tx_index_bound_bits:
        raise ValueError("source transaction-index field is too small for its bound")
    if schema.output_index_bytes * 8 < schema.source_output_index_bound_bits:
        raise ValueError("output-index field is too small for its bound")
    if schema.hash_bytes != hashlib.sha256().digest_size:
        raise ValueError("normalized sparse-tree schema requires 32-byte SHA-256 hashes")
    if schema.bundle_output_count_max != 64:
        raise ValueError("normalized finalized bundles require output_count <= 64")
    if schema.bundle_output_count_bytes * 8 < schema.bundle_output_count_max.bit_length():
        raise ValueError("bundle output-count field is too small for the batch cap")
    if schema.bundle_source_tx_index_bytes != schema.proof_request_source_tx_index_bytes:
        raise ValueError("bundle and proof-request source transaction indices must match")


def _normalized_domain_hash(domain: bytes, *parts: bytes) -> bytes:
    digest = hashlib.sha256()
    digest.update(domain)
    for part in parts:
        digest.update(part)
    return digest.digest()


def source_burn_output_slot(
    source_tx_index: int,
    output_index: int,
    schema: NormalizedWireSchema | None = None,
) -> int:
    """Return the injective fixed-tree slot ``16*t+j`` after strict bounds."""

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    if (
        isinstance(source_tx_index, bool)
        or not isinstance(source_tx_index, int)
        or not 0 <= source_tx_index < concrete_schema.source_tx_index_limit
    ):
        raise ValueError(
            f"source_tx_index must satisfy 0 <= t < {concrete_schema.source_tx_index_limit}"
        )
    if (
        isinstance(output_index, bool)
        or not isinstance(output_index, int)
        or not 0 <= output_index < concrete_schema.source_outputs_per_transaction
    ):
        raise ValueError(
            "output_index must satisfy 0 <= j < "
            f"{concrete_schema.source_outputs_per_transaction}"
        )
    slot = (
        source_tx_index * concrete_schema.source_outputs_per_transaction
        + output_index
    )
    if not 0 <= slot < concrete_schema.source_burn_output_tree_capacity:
        raise AssertionError("validated source burn-output slot escaped fixed tree")
    return slot


def source_burn_output_path_directions(
    source_tx_index: int,
    output_index: int,
    schema: NormalizedWireSchema | None = None,
) -> tuple[int, ...]:
    """Bottom-up left/right directions derived from the 20 low slot bits."""

    concrete_schema = schema or NormalizedWireSchema()
    slot = source_burn_output_slot(source_tx_index, output_index, concrete_schema)
    return tuple(
        (slot >> level) & 1
        for level in range(concrete_schema.source_burn_output_merkle_depth)
    )


def source_burn_empty_hashes(
    schema: NormalizedWireSchema | None = None,
) -> tuple[bytes, ...]:
    """Precomputed EMPTY hash for the leaf and each of 20 subtree levels."""

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    empty_hashes = [_normalized_domain_hash(SOURCE_BURN_EMPTY_LEAF_DOMAIN)]
    for _ in range(concrete_schema.source_burn_output_merkle_depth):
        child = empty_hashes[-1]
        empty_hashes.append(
            _normalized_domain_hash(SOURCE_BURN_INTERNAL_NODE_DOMAIN, child, child)
        )
    return tuple(empty_hashes)


def source_burn_output_leaf_hash(
    output_payload: bytes,
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Hash one exact 84-byte proof-bound burn output with a leaf domain."""

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    payload = bytes(output_payload)
    if len(payload) != concrete_schema.output_payload_bytes:
        raise ValueError(
            "source burn-output leaf requires exactly "
            f"{concrete_schema.output_payload_bytes} payload bytes"
        )
    return _normalized_domain_hash(SOURCE_BURN_OUTPUT_LEAF_DOMAIN, payload)


def source_burn_internal_node_hash(
    left: bytes,
    right: bytes,
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Hash an ordered sparse-tree child pair with the internal-node domain."""

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    left_hash = bytes(left)
    right_hash = bytes(right)
    if len(left_hash) != concrete_schema.hash_bytes or len(right_hash) != concrete_schema.hash_bytes:
        raise ValueError("sparse-tree children must be exactly one hash each")
    return _normalized_domain_hash(
        SOURCE_BURN_INTERNAL_NODE_DOMAIN, left_hash, right_hash
    )


def build_source_burn_root_canonical_sorted_updates(
    outputs_by_slot: Mapping[int, bytes],
    schema: NormalizedWireSchema | None = None,
) -> tuple[bytes, int]:
    """Execute the costed canonical builder and return `(root, hash_ops)`.

    Starting from precomputed EMPTY levels, occupied slots are inserted in
    increasing order.  Every insertion recomputes its leaf and all 20 ancestors
    even when a previous insertion touched part of that path.  Consequently the
    executable count is exactly ``21*len(outputs_by_slot)``; no cross-insertion
    hash-reuse credit is taken.
    """

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    empty_hashes = source_burn_empty_hashes(concrete_schema)
    levels: list[dict[int, bytes]] = [
        {} for _ in range(concrete_schema.source_burn_output_merkle_depth + 1)
    ]
    normalized_outputs: dict[int, bytes] = {}
    for slot, payload in outputs_by_slot.items():
        if isinstance(slot, bool) or not isinstance(slot, int):
            raise ValueError("sparse-tree slots must be integer indices")
        if not 0 <= slot < concrete_schema.source_burn_output_tree_capacity:
            raise ValueError("sparse-tree slot is outside the fixed 2^20 capacity")
        normalized_outputs[slot] = bytes(payload)

    hash_operations = 0
    for slot in sorted(normalized_outputs):
        node = source_burn_output_leaf_hash(
            normalized_outputs[slot], concrete_schema
        )
        hash_operations += 1
        index = slot
        levels[0][index] = node
        for level in range(concrete_schema.source_burn_output_merkle_depth):
            sibling = levels[level].get(index ^ 1, empty_hashes[level])
            if index & 1:
                node = source_burn_internal_node_hash(
                    sibling, node, concrete_schema
                )
            else:
                node = source_burn_internal_node_hash(
                    node, sibling, concrete_schema
                )
            hash_operations += 1
            index >>= 1
            levels[level + 1][index] = node

    expected_operations = (
        concrete_schema.source_burn_output_merkle_depth + 1
    ) * len(normalized_outputs)
    if hash_operations != expected_operations:
        raise AssertionError("canonical sparse-update accounting identity failed")
    return levels[-1].get(0, empty_hashes[-1]), hash_operations


def build_source_burn_sparse_proof(
    outputs_by_slot: Mapping[int, bytes],
    source_tx_index: int,
    output_index: int,
    schema: NormalizedWireSchema | None = None,
) -> tuple[bytes, tuple[bytes, ...]]:
    """Build a fixed-depth sparse root and an exact 20-sibling target proof.

    This executable helper represents the canonical layout, including gaps.
    Resource accounting deliberately uses a simpler reproducible construction
    rule: sorted occupied slots are applied one by one from the precomputed
    EMPTY root, charging one leaf plus 20 ancestors per output and intentionally
    taking no cross-insertion hash-reuse credit.
    """

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    target_slot = source_burn_output_slot(
        source_tx_index, output_index, concrete_schema
    )
    normalized_outputs: dict[int, bytes] = {}
    for slot, payload in outputs_by_slot.items():
        if isinstance(slot, bool) or not isinstance(slot, int):
            raise ValueError("sparse-tree slots must be integer indices")
        if not 0 <= slot < concrete_schema.source_burn_output_tree_capacity:
            raise ValueError("sparse-tree slot is outside the fixed 2^20 capacity")
        normalized_outputs[slot] = bytes(payload)
    if target_slot not in normalized_outputs:
        raise ValueError("target output is absent from the sparse burn-output tree")

    empty_hashes = source_burn_empty_hashes(concrete_schema)
    nodes = {
        slot: source_burn_output_leaf_hash(payload, concrete_schema)
        for slot, payload in normalized_outputs.items()
    }
    siblings: list[bytes] = []
    target_index = target_slot
    for level in range(concrete_schema.source_burn_output_merkle_depth):
        siblings.append(nodes.get(target_index ^ 1, empty_hashes[level]))
        parents: dict[int, bytes] = {}
        for parent in {index >> 1 for index in nodes}:
            left = nodes.get(2 * parent, empty_hashes[level])
            right = nodes.get(2 * parent + 1, empty_hashes[level])
            parents[parent] = source_burn_internal_node_hash(
                left, right, concrete_schema
            )
        nodes = parents
        target_index >>= 1
    return nodes.get(0, empty_hashes[-1]), tuple(siblings)


def verify_source_burn_sparse_proof(
    output_payload: bytes,
    source_tx_index: int,
    output_index: int,
    sibling_hashes: Sequence[bytes],
    expected_root: bytes,
    schema: NormalizedWireSchema | None = None,
) -> bool:
    """Conceptually verify a source proof using request-derived directions."""

    concrete_schema = schema or NormalizedWireSchema()
    try:
        directions = source_burn_output_path_directions(
            source_tx_index, output_index, concrete_schema
        )
        siblings = tuple(bytes(item) for item in sibling_hashes)
        root = bytes(expected_root)
        if len(siblings) != concrete_schema.source_burn_output_merkle_depth:
            return False
        if len(root) != concrete_schema.hash_bytes or any(
            len(item) != concrete_schema.hash_bytes for item in siblings
        ):
            return False
        node = source_burn_output_leaf_hash(output_payload, concrete_schema)
    except (TypeError, ValueError):
        return False
    for direction, sibling in zip(directions, siblings, strict=True):
        if direction == 0:
            node = source_burn_internal_node_hash(node, sibling, concrete_schema)
        else:
            node = source_burn_internal_node_hash(sibling, node, concrete_schema)
    return hmac.compare_digest(node, root)


def proof_response_request_id_from_signed_request(
    signed_request: bytes,
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Bind a response to the retained authenticated 132-byte request."""

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    request = bytes(signed_request)
    if len(request) != concrete_schema.proof_request_signed_total_bytes:
        raise ValueError(
            "request binding requires the exact authenticated signed request "
            f"({concrete_schema.proof_request_signed_total_bytes} bytes)"
        )
    return _normalized_domain_hash(PROOF_REQUEST_ID_DOMAIN, request)[
        : concrete_schema.proof_response_request_id_bytes
    ]


def proof_response_binds_signed_request(
    response_request_id: bytes,
    signed_request: bytes,
    schema: NormalizedWireSchema | None = None,
) -> bool:
    """Return whether the response id binds the exact retained request bytes."""

    concrete_schema = schema or NormalizedWireSchema()
    try:
        request_id = bytes(response_request_id)
        if len(request_id) != concrete_schema.proof_response_request_id_bytes:
            return False
        expected = proof_response_request_id_from_signed_request(
            signed_request, concrete_schema
        )
    except (TypeError, ValueError):
        return False
    return hmac.compare_digest(request_id, expected)


@dataclass(frozen=True)
class FinalizedBundleOutputGroup:
    """Canonical nested output group for one ordered certified source record."""

    signed_source_record: bytes
    global_version: int
    outputs: tuple[tuple[int, bytes], ...]


def normalized_receiver_id(receiver_label: str) -> bytes:
    """Map an emulator receiver label to the canonical raw 32-byte wire id."""

    if not isinstance(receiver_label, str) or not receiver_label:
        raise ValueError("receiver label must be a non-empty string")
    return _normalized_domain_hash(RECEIVER_ID_DOMAIN, receiver_label.encode("utf-8"))


def normalized_tx_id_bytes(tx_id: int | bytes) -> bytes:
    """Encode a transaction id as raw32 (integer inputs use u256 big-endian)."""

    if isinstance(tx_id, bool):
        raise ValueError("transaction id must be raw32 or a u256 integer")
    if isinstance(tx_id, int):
        if not 0 <= tx_id < 2**256:
            raise ValueError("integer transaction id must fit u256")
        return tx_id.to_bytes(32, "big")
    raw = bytes(tx_id)
    if len(raw) != 32:
        raise ValueError("raw transaction id must contain exactly 32 bytes")
    return raw


def normalized_claim_key(
    source_shard: int,
    tx_id: int | bytes,
    output_index: int,
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Return H(claim-domain || u32 source || txid32 || u32 output index)."""

    concrete_schema = schema or NormalizedWireSchema()
    if not 0 <= source_shard < 2 ** (8 * concrete_schema.output_source_shard_bytes):
        raise ValueError("source shard does not fit u32")
    source_burn_output_slot(0, output_index, concrete_schema)
    return _normalized_domain_hash(
        CLAIM_KEY_DOMAIN,
        source_shard.to_bytes(concrete_schema.output_source_shard_bytes, "big"),
        normalized_tx_id_bytes(tx_id),
        output_index.to_bytes(concrete_schema.output_index_bytes, "big"),
    )


def encode_proof_bound_output_payload(
    *,
    source_shard: int,
    destination_shard: int,
    tx_id: int | bytes,
    output_index: int,
    receiver_id: bytes,
    amount: int,
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Encode the exact `(u32,u32,raw32,u32,raw32,u64)` 84-byte output."""

    concrete_schema = schema or NormalizedWireSchema()
    shard_limit = 2 ** (8 * concrete_schema.output_source_shard_bytes)
    if not 0 <= source_shard < shard_limit or not 0 <= destination_shard < shard_limit:
        raise ValueError("shard id does not fit u32")
    source_burn_output_slot(0, output_index, concrete_schema)
    receiver = bytes(receiver_id)
    if len(receiver) != concrete_schema.output_receiver_bytes:
        raise ValueError("receiver id must be raw32")
    if not 0 <= amount < 2 ** (8 * concrete_schema.output_amount_bytes):
        raise ValueError("amount does not fit u64")
    encoded = (
        source_shard.to_bytes(concrete_schema.output_source_shard_bytes, "big")
        + destination_shard.to_bytes(
            concrete_schema.output_destination_shard_bytes, "big"
        )
        + normalized_tx_id_bytes(tx_id)
        + output_index.to_bytes(concrete_schema.output_index_bytes, "big")
        + receiver
        + amount.to_bytes(concrete_schema.output_amount_bytes, "big")
    )
    if len(encoded) != concrete_schema.output_payload_bytes:
        raise AssertionError("proof-bound output exact-layout identity failed")
    return encoded


def proof_bound_output_index(
    output_payload: bytes,
    schema: NormalizedWireSchema | None = None,
) -> int:
    """Decode the canonical big-endian output index from an 84-byte output."""

    concrete_schema = schema or NormalizedWireSchema()
    payload = bytes(output_payload)
    if len(payload) != concrete_schema.output_payload_bytes:
        raise ValueError("proof-bound output payload has the wrong length")
    start = concrete_schema.output_index_offset_bytes
    end = start + concrete_schema.output_index_bytes
    output_index = int.from_bytes(payload[start:end], "big")
    if output_index >= concrete_schema.source_outputs_per_transaction:
        raise ValueError("proof-bound output index exceeds J_max=16")
    return output_index


def source_burn_output_root_from_signed_record(
    signed_source_record: bytes,
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Extract the committed burn-output root from an exact signed SC."""

    concrete_schema = schema or NormalizedWireSchema()
    record = bytes(signed_source_record)
    if len(record) != concrete_schema.signed_source_record_bytes:
        raise ValueError("certified source record has the wrong length")
    start = concrete_schema.source_burn_output_root_offset_bytes
    end = start + concrete_schema.source_burn_output_merkle_root_bytes
    return record[start:end]


def encode_finalized_bundle_output_groups(
    groups: Sequence[FinalizedBundleOutputGroup],
    schema: NormalizedWireSchema | None = None,
) -> bytes:
    """Serialize the canonical nested `(SC, version, count, outputs)` section.

    The outer lower header supplies ``record_count=len(groups)``.  Each output
    entry adds only its four-byte source transaction index; the output index is
    already inside the 84-byte payload.  Entries must be strictly increasing by
    ``(source_tx_index, output_index)`` so consumers need no external grouping.
    """

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    encoded = bytearray()
    for group in groups:
        record = bytes(group.signed_source_record)
        if len(record) != concrete_schema.signed_source_record_bytes:
            raise ValueError("certified source record has the wrong length")
        if not 0 <= group.global_version < 1 << (
            8 * concrete_schema.global_version_bytes
        ):
            raise ValueError("global version does not fit its wire field")
        outputs = tuple(group.outputs)
        if len(outputs) > concrete_schema.bundle_output_count_max:
            raise ValueError("bundle output_count exceeds the fixed cap 64")
        normalized_entries: list[tuple[int, int, bytes]] = []
        for source_tx_index, output_payload in outputs:
            payload = bytes(output_payload)
            output_index = proof_bound_output_index(payload, concrete_schema)
            source_burn_output_slot(
                source_tx_index, output_index, concrete_schema
            )
            normalized_entries.append((source_tx_index, output_index, payload))
        locators = [(item[0], item[1]) for item in normalized_entries]
        if locators != sorted(locators) or len(set(locators)) != len(locators):
            raise ValueError(
                "bundle output entries must be unique and sorted by (t,j)"
            )
        encoded.extend(record)
        encoded.extend(
            group.global_version.to_bytes(
                concrete_schema.global_version_bytes, "big"
            )
        )
        encoded.extend(
            len(normalized_entries).to_bytes(
                concrete_schema.bundle_output_count_bytes, "big"
            )
        )
        for source_tx_index, _, payload in normalized_entries:
            encoded.extend(
                source_tx_index.to_bytes(
                    concrete_schema.bundle_source_tx_index_bytes, "big"
                )
            )
            encoded.extend(payload)
    return bytes(encoded)


def decode_finalized_bundle_output_groups(
    encoded_groups: bytes,
    record_count: int,
    schema: NormalizedWireSchema | None = None,
) -> tuple[FinalizedBundleOutputGroup, ...]:
    """Parse exactly ``record_count`` nested groups and reject trailing bytes."""

    concrete_schema = schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    if isinstance(record_count, bool) or not isinstance(record_count, int) or record_count < 0:
        raise ValueError("record_count must be a non-negative integer")
    data = memoryview(bytes(encoded_groups))
    offset = 0

    def take(length: int, label: str) -> bytes:
        nonlocal offset
        if offset + length > len(data):
            raise ValueError(f"truncated finalized-bundle {label}")
        value = bytes(data[offset : offset + length])
        offset += length
        return value

    groups: list[FinalizedBundleOutputGroup] = []
    for _ in range(record_count):
        record = take(
            concrete_schema.signed_source_record_bytes, "certified source record"
        )
        version = int.from_bytes(
            take(concrete_schema.global_version_bytes, "global version"), "big"
        )
        output_count = int.from_bytes(
            take(concrete_schema.bundle_output_count_bytes, "output count"), "big"
        )
        if output_count > concrete_schema.bundle_output_count_max:
            raise ValueError("bundle output_count exceeds the fixed cap 64")
        outputs: list[tuple[int, bytes]] = []
        for _ in range(output_count):
            source_tx_index = int.from_bytes(
                take(
                    concrete_schema.bundle_source_tx_index_bytes,
                    "source transaction index",
                ),
                "big",
            )
            payload = take(concrete_schema.output_payload_bytes, "output payload")
            output_index = proof_bound_output_index(payload, concrete_schema)
            source_burn_output_slot(
                source_tx_index, output_index, concrete_schema
            )
            outputs.append((source_tx_index, payload))
        locators = [
            (source_tx_index, proof_bound_output_index(payload, concrete_schema))
            for source_tx_index, payload in outputs
        ]
        if locators != sorted(locators) or len(set(locators)) != len(locators):
            raise ValueError(
                "bundle output entries must be unique and sorted by (t,j)"
            )
        groups.append(
            FinalizedBundleOutputGroup(
                signed_source_record=record,
                global_version=version,
                outputs=tuple(outputs),
            )
        )
    if offset != len(data):
        raise ValueError("trailing bytes after finalized-bundle output groups")
    return tuple(groups)


def verify_finalized_bundle_output_group_root(
    group: FinalizedBundleOutputGroup,
    schema: NormalizedWireSchema | None = None,
) -> bool:
    """Reconstruct one SC root using only fields serialized in its group."""

    concrete_schema = schema or NormalizedWireSchema()
    outputs_by_slot: dict[int, bytes] = {}
    for source_tx_index, payload in group.outputs:
        try:
            output_index = proof_bound_output_index(payload, concrete_schema)
            slot = source_burn_output_slot(
                source_tx_index, output_index, concrete_schema
            )
        except (TypeError, ValueError):
            return False
        if slot in outputs_by_slot:
            return False
        outputs_by_slot[slot] = bytes(payload)
    expected_root = source_burn_output_root_from_signed_record(
        group.signed_source_record, concrete_schema
    )
    actual_root, _ = build_source_burn_root_canonical_sorted_updates(
        outputs_by_slot, concrete_schema
    )
    return hmac.compare_digest(actual_root, expected_root)


def committee_bad_probability_binomial(
    committee_size: int, adversarial_probability: float
) -> float:
    """Independent-seat illustration Pr[X >= f+1], f=floor((n-1)/3)."""

    if committee_size <= 0 or not 0.0 <= adversarial_probability <= 1.0:
        raise ValueError("invalid binomial committee parameters")
    f_byzantine = (committee_size - 1) // 3
    return float(
        sum(
            math.comb(committee_size, count)
            * adversarial_probability**count
            * (1.0 - adversarial_probability) ** (committee_size - count)
            for count in range(f_byzantine + 1, committee_size + 1)
        )
    )


def committee_bad_probability_hypergeometric(
    committee_size: int,
    adversarial_population: int,
    total_population: int,
) -> float:
    """Without-replacement illustration Pr[X >= f+1]."""

    if (
        committee_size <= 0
        or total_population <= 0
        or committee_size > total_population
        or adversarial_population < 0
        or adversarial_population > total_population
    ):
        raise ValueError("invalid hypergeometric committee parameters")
    f_byzantine = (committee_size - 1) // 3
    lower = max(f_byzantine + 1, committee_size - (total_population - adversarial_population))
    upper = min(committee_size, adversarial_population)
    if lower > upper:
        return 0.0
    numerator = sum(
        math.comb(adversarial_population, count)
        * math.comb(
            total_population - adversarial_population,
            committee_size - count,
        )
        for count in range(lower, upper + 1)
    )
    return float(numerator / math.comb(total_population, committee_size))


def build_normalized_committee_sensitivity_rows(
    *,
    shard_counts: tuple[int, ...] = (16, 64, 256),
    committee_sizes: tuple[int, ...] = (16, 31, 64, 100, 127, 256),
    adversarial_probabilities: tuple[float, ...] = (0.1, 0.2, 0.25, 0.3),
    total_population: int = 10_000,
) -> list[dict[str, Any]]:
    """Cost/security table for illustrative conditional committee choices."""

    rows: list[dict[str, Any]] = []
    for committee_size in committee_sizes:
        f_byzantine = (committee_size - 1) // 3
        schema = NormalizedWireSchema(
            committee_validators=committee_size,
            f_byzantine=f_byzantine,
            source_attesters=committee_size,
            signer_bitmap_bytes=math.ceil(committee_size / 8),
        )
        validate_normalized_wire_schema(schema)
        retention_shared_bytes = (
            schema.signed_source_record_bytes
            + schema.lower_header_bytes
            + schema.lower_finality_certificate_bytes
            + schema.lower_record_index_bytes
            + schema.lower_record_merkle_depth * schema.hash_bytes
        )
        retention_wire_bytes_per_record_copy = (
            schema.message_header_bytes + retention_shared_bytes
        )
        retention_signature_verifications_per_record_copy = 2 * schema.quorum + 1
        retention_hash_verifications_per_record_copy = (
            schema.lower_record_merkle_depth + 1
        )
        retention_output_witness_bytes = (
            schema.output_payload_bytes + schema.source_burn_output_path_bytes
        )
        source_hashes_per_output = schema.source_burn_output_merkle_depth + 1
        for adversarial_probability in adversarial_probabilities:
            adversarial_population = round(
                adversarial_probability * total_population
            )
            bad_binomial = committee_bad_probability_binomial(
                committee_size, adversarial_probability
            )
            bad_hypergeometric = committee_bad_probability_hypergeometric(
                committee_size,
                adversarial_population,
                total_population,
            )
            for shard_count in shard_counts:
                rows.append(
                    {
                        "interpretation": "illustrative conditional committee; not a production-security claim",
                        "committee_size_n": committee_size,
                        "f_byzantine": f_byzantine,
                        "quorum_2f_plus_1": schema.quorum,
                        "adversarial_seat_probability_p": adversarial_probability,
                        "shard_count_N": shard_count,
                        "committees_per_epoch_union_bound": shard_count + 1,
                        "p_bad_independent_binomial": bad_binomial,
                        "system_union_bound_independent": min(
                            1.0, (shard_count + 1) * bad_binomial
                        ),
                        "without_replacement_population": total_population,
                        "without_replacement_adversarial_nodes": adversarial_population,
                        "p_bad_without_replacement_hypergeometric": bad_hypergeometric,
                        "system_union_bound_without_replacement": min(
                            1.0,
                            (shard_count + 1) * bad_hypergeometric,
                        ),
                        "source_core_record_bytes": schema.source_core_record_bytes,
                        "source_burn_output_merkle_root_bytes": (
                            schema.source_burn_output_merkle_root_bytes
                        ),
                        "certified_source_record_bytes": schema.signed_source_record_bytes,
                        "lower_finality_certificate_bytes": schema.lower_finality_certificate_bytes,
                        "source_attestation_vote_bytes_each": schema.source_attestation_vote_bytes,
                        "source_vote_collection_bytes_per_record": (
                            schema.quorum * schema.source_attestation_vote_bytes
                        ),
                        "source_burn_sparse_tree_depth": (
                            schema.source_burn_output_merkle_depth
                        ),
                        "source_root_hashes_per_output_per_construction": (
                            source_hashes_per_output
                        ),
                        "source_root_hashes_per_output_proposer": (
                            source_hashes_per_output
                        ),
                        "source_root_hashes_per_output_all_attesters": (
                            committee_size * source_hashes_per_output
                        ),
                        "source_root_hashes_per_output_one_bundle_consumer": (
                            source_hashes_per_output
                        ),
                        "source_root_hashes_per_output_proposer_attesters_one_consumer": (
                            (committee_size + 2) * source_hashes_per_output
                        ),
                        "sharder_claim_source_path_hashes_per_output": (
                            source_hashes_per_output
                        ),
                        "sharder_claim_lower_path_hashes_per_output": (
                            schema.lower_record_merkle_depth + 1
                        ),
                        "sharder_claim_total_hashes_per_output": (
                            source_hashes_per_output
                            + schema.lower_record_merkle_depth
                            + 1
                        ),
                        "sharder_signed_proof_request_bytes_each": (
                            schema.proof_request_signed_total_bytes
                        ),
                        "sharder_dynamic_request_bound_proof_response_bytes_each": (
                            schema.proof_response_bytes()
                        ),
                        "retention_shared_material_bytes_per_record_copy": (
                            retention_shared_bytes
                        ),
                        "retention_materialization_wire_bytes_per_record_copy": (
                            retention_wire_bytes_per_record_copy
                        ),
                        "retention_materialization_wire_bytes_per_record_all_source_signers": (
                            schema.quorum * retention_wire_bytes_per_record_copy
                        ),
                        "retention_materialization_signature_verifications_per_record_copy": (
                            retention_signature_verifications_per_record_copy
                        ),
                        "retention_materialization_signature_verifications_per_record_all_source_signers": (
                            schema.quorum
                            * retention_signature_verifications_per_record_copy
                        ),
                        "retention_materialization_hash_verifications_per_record_copy": (
                            retention_hash_verifications_per_record_copy
                        ),
                        "retention_materialization_hash_verifications_per_record_all_source_signers": (
                            schema.quorum
                            * retention_hash_verifications_per_record_copy
                        ),
                        "retention_materialization_service_units_per_record_all_source_signers": (
                            schema.quorum
                        ),
                        "retention_output_witness_bytes_each": (
                            retention_output_witness_bytes
                        ),
                        "retention_durable_unique_bytes_for_P1_A1": (
                            retention_shared_bytes + retention_output_witness_bytes
                        ),
                        "retention_durable_systemwide_bytes_for_P1_A1": (
                            schema.quorum
                            * (retention_shared_bytes + retention_output_witness_bytes)
                        ),
                        "normalized_reference_hash_budget_ops_per_sec": 800_000,
                    }
                )
    return rows


@dataclass(frozen=True)
class AccountingConfig:
    n_validators: int = 16
    f_byzantine: int = 5
    merkle_depth: int = 20
    consumer_bundle_copies: int = 1
    batch_sizes: tuple[int, ...] = DEFAULT_BATCH_SIZES

    @property
    def quorum(self) -> int:
        return 2 * self.f_byzantine + 1


@dataclass(frozen=True)
class NormalizedResourceCost:
    """Resource demand charged by the normalized DES coordination queue.

    ``physical_records`` is deliberately distinct from
    ``application_records``.  COE orders one physical record per transfer,
    whereas Sharder may place several application burns in one signed source
    digest.  The same byte, verification, and logical service boundaries are
    then applied to every protocol by :func:`normalized_resource_cost`.
    """

    physical_records: int
    application_records: int
    total_bytes: int
    byte_components: dict[str, int]
    signature_generations: int
    source_candidate_signature_generations: int
    source_attestation_signature_generations: int
    lower_consensus_signature_generations: int
    claim_signature_generations: int
    signature_verifications: int
    hash_verifications: int
    service_units: int
    signed_record_bytes: int
    source_candidate_dissemination_bytes: int
    source_candidate_dissemination_signature_verifications: int
    source_candidate_dissemination_service_units: int
    source_attestation_collection_bytes: int
    source_attestation_collection_signature_verifications: int
    source_attestation_collection_service_units: int
    source_root_proposer_hash_operations: int
    source_root_attester_hash_verifications: int
    source_root_bundle_consumer_hash_verifications: int
    source_root_hash_operations: int
    lower_record_merkle_hash_verifications: int
    bundle_consumer_signature_verifications: int
    bundle_consumer_service_units: int
    claim_proof_signature_verifications: int
    claim_proof_hash_verifications: int
    claim_source_output_merkle_hash_verifications: int
    claim_lower_record_merkle_hash_verifications: int
    claim_proof_service_units: int
    retention_materialization_bytes: int
    retention_materialization_signature_verifications: int
    retention_materialization_hash_verifications: int
    retention_materialization_service_units: int
    bundle_source_locator_framing_bytes: int
    shared_committee_bytes: int
    fanout_bytes: int
    proof_bytes: int


def normalized_committee_config(
    shard_count: int,
    *,
    merkle_depth: int = 20,
    fanout_copies: int,
) -> AccountingConfig:
    """Build an analytical fixed-committee configuration with explicit fanout.

    This helper is not the normalized DES dissemination rule.  The DES passes
    the number of distinct destination shards in each finalized batch, while
    broadcast-all-``N`` is an explicitly named sensitivity.
    """

    if shard_count < 2:
        raise ValueError("shard_count must be at least 2")
    return AccountingConfig(
        n_validators=16,
        f_byzantine=5,
        merkle_depth=merkle_depth,
        consumer_bundle_copies=fanout_copies,
        batch_sizes=(1,),
    )


def parse_positive_int_list(value: str) -> tuple[int, ...]:
    values = tuple(int(item.strip()) for item in value.split(",") if item.strip())
    if not values or any(item <= 0 for item in values):
        raise argparse.ArgumentTypeError("batch sizes must be comma-separated positive integers")
    if len(set(values)) != len(values):
        raise argparse.ArgumentTypeError("batch sizes must not contain duplicates")
    return values


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate deterministic analytical wire accounting for the FGCS revision."
    )
    parser.add_argument("--n", type=int, default=16, help="Lower-chain validator count (default: 16).")
    parser.add_argument("--f", type=int, default=5, help="Maximum Byzantine validators (default: 5).")
    parser.add_argument(
        "--merkle-depth",
        type=int,
        default=20,
        help="Merkle proof sibling count in each Sharder proof response (default: 20).",
    )
    parser.add_argument(
        "--consumer-bundle-copies",
        type=int,
        default=1,
        help="Logical copies of each finalized-output bundle leaving the lower chain (default: 1).",
    )
    parser.add_argument(
        "--batch-sizes",
        type=parse_positive_int_list,
        default=DEFAULT_BATCH_SIZES,
        help="Comma-separated ordered-record batch sizes (default: 1,4,16,32,64).",
    )
    parser.add_argument(
        "--schema-json",
        type=Path,
        default=None,
        help="Optional JSON object overriding fields in WireSizeSchema.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Output directory (default: results/revision_accounting).",
    )
    parser.add_argument(
        "--tag",
        type=str,
        default=None,
        help="Optional filename tag; default is a local timestamp.",
    )
    return parser.parse_args()


def validate_config(config: AccountingConfig) -> None:
    if config.n_validators <= 0:
        raise ValueError("n_validators must be positive")
    if config.f_byzantine < 0:
        raise ValueError("f_byzantine must be non-negative")
    if config.n_validators < 3 * config.f_byzantine + 1:
        raise ValueError("Tendermint safety requires n >= 3f + 1")
    if config.quorum > config.n_validators:
        raise ValueError("2f+1 quorum cannot exceed n")
    if config.merkle_depth <= 0:
        raise ValueError("merkle_depth must be positive")
    if config.consumer_bundle_copies <= 0:
        raise ValueError("consumer_bundle_copies must be positive")
    if not config.batch_sizes or any(size <= 0 for size in config.batch_sizes):
        raise ValueError("batch_sizes must contain positive integers")


def load_schema(path: Path | None) -> WireSizeSchema:
    schema = WireSizeSchema()
    if path is None:
        return schema

    with path.resolve().open("r", encoding="utf-8") as handle:
        overrides = json.load(handle)
    if not isinstance(overrides, dict):
        raise ValueError("schema JSON must contain one object")

    valid_fields = {item.name for item in fields(WireSizeSchema)}
    unknown = sorted(set(overrides) - valid_fields)
    if unknown:
        raise ValueError(f"unknown schema fields: {', '.join(unknown)}")
    for key, value in overrides.items():
        if not isinstance(value, int) or value <= 0:
            raise ValueError(f"schema field {key} must be a positive integer")
    return replace(schema, **overrides)


def derived_wire_sizes(schema: WireSizeSchema, config: AccountingConfig) -> dict[str, int]:
    transfer_reference = (
        2 * schema.shard_id_bytes
        + schema.tx_id_bytes
        + schema.amount_bytes
        + schema.nonce_bytes
    )
    digest_core = schema.shard_id_bytes + schema.upper_height_bytes + schema.hash_bytes
    # Canonical proposal record: shard id, upper height, upper block hash,
    # post-state root, and one compact source-checkpoint/availability aggregate.
    digest_record = digest_core + schema.hash_bytes + schema.signature_bytes
    lower_header = (
        schema.message_header_bytes
        + schema.epoch_bytes
        + schema.lower_height_bytes
        + schema.round_bytes
        + 2 * schema.hash_bytes  # parent and validator-set roots
        + schema.public_key_bytes
        + schema.timestamp_bytes
        + schema.vrf_proof_bytes
        + schema.lower_header_extra_bytes
        + schema.signature_bytes
    )
    vote = (
        schema.message_header_bytes
        + schema.message_type_bytes
        + schema.epoch_bytes
        + schema.lower_height_bytes
        + schema.round_bytes
        + schema.hash_bytes
        + schema.validator_id_bytes
        + schema.signature_bytes
    )
    finality_certificate = (
        schema.message_header_bytes
        + schema.epoch_bytes
        + schema.lower_height_bytes
        + schema.round_bytes
        + schema.hash_bytes
        + math.ceil(config.n_validators / 8)
        + config.quorum * (schema.validator_id_bytes + schema.signature_bytes)
    )
    digest_ingress_core = (
        schema.message_header_bytes + digest_core + schema.signature_bytes
    )
    ordered_record = digest_record + schema.global_version_bytes
    proof_request = (
        schema.message_header_bytes
        + schema.proof_request_fixed_bytes
        + schema.shard_id_bytes
        + schema.tx_id_bytes
        + schema.global_version_bytes
        + schema.signature_bytes
    )
    proof_response = (
        schema.message_header_bytes
        + schema.proof_response_fixed_bytes
        + schema.tx_id_bytes
        + schema.global_version_bytes
        + schema.hash_bytes  # ordered state root
        + config.merkle_depth * schema.hash_bytes
        + schema.signature_bytes
    )

    two_pc_prepare = (
        schema.message_header_bytes + transfer_reference + schema.hash_bytes + schema.signature_bytes
    )
    two_pc_vote = (
        schema.message_header_bytes
        + schema.tx_id_bytes
        + schema.shard_id_bytes
        + schema.status_bytes
        + schema.signature_bytes
    )
    two_pc_commit = (
        schema.message_header_bytes
        + schema.tx_id_bytes
        + schema.global_version_bytes
        + schema.status_bytes
        + schema.signature_bytes
    )
    two_pc_ack = (
        schema.message_header_bytes + schema.tx_id_bytes + schema.status_bytes + schema.signature_bytes
    )
    relay_submit = (
        schema.message_header_bytes + transfer_reference + schema.hash_bytes + schema.signature_bytes
    )
    relay_forward = relay_submit + schema.shard_id_bytes
    relay_ack = two_pc_ack

    return {
        "transfer_reference_bytes": transfer_reference,
        "digest_core_bytes": digest_core,
        "state_root_bytes": schema.hash_bytes,
        "availability_attestation_bytes": schema.signature_bytes,
        "digest_record_bytes": digest_record,
        "lower_block_header_bytes": lower_header,
        "vote_bytes": vote,
        "finality_certificate_bytes": finality_certificate,
        "digest_ingress_core_bytes": digest_ingress_core,
        "ordered_record_bytes": ordered_record,
        "proof_request_bytes": proof_request,
        "proof_response_bytes": proof_response,
        "two_pc_prepare_bytes": two_pc_prepare,
        "two_pc_vote_bytes": two_pc_vote,
        "two_pc_commit_bytes": two_pc_commit,
        "two_pc_ack_bytes": two_pc_ack,
        "relay_submit_bytes": relay_submit,
        "relay_forward_bytes": relay_forward,
        "relay_ack_bytes": relay_ack,
    }


BYTE_COMPONENTS = (
    "application_auxiliary_bytes",
    "digest_ingress_bytes",
    "state_root_publication_bytes",
    "bft_block_broadcast_bytes",
    "bft_prevote_bytes",
    "bft_precommit_bytes",
    "bft_finality_certificate_bytes",
    "ordered_output_delivery_bytes",
    "proof_request_bytes",
    "proof_response_bytes",
    "retention_materialization_bytes",
)


def empty_components() -> dict[str, int]:
    return {name: 0 for name in BYTE_COMPONENTS}


def lower_chain_components(
    batch_size: int,
    schema: WireSizeSchema,
    config: AccountingConfig,
    sizes: dict[str, int],
) -> dict[str, int]:
    lower_block_bytes = sizes["lower_block_header_bytes"] + batch_size * sizes["digest_record_bytes"]
    output_bundle_bytes = (
        schema.message_header_bytes
        + sizes["finality_certificate_bytes"]
        + batch_size * sizes["ordered_record_bytes"]
    )
    return {
        "digest_ingress_bytes": batch_size * sizes["digest_ingress_core_bytes"],
        "state_root_publication_bytes": batch_size * sizes["state_root_bytes"],
        "bft_block_broadcast_bytes": (config.n_validators - 1) * lower_block_bytes,
        "bft_prevote_bytes": config.n_validators * (config.n_validators - 1) * sizes["vote_bytes"],
        "bft_precommit_bytes": config.n_validators * (config.n_validators - 1) * sizes["vote_bytes"],
        "bft_finality_certificate_bytes": (
            config.n_validators - 1
        )
        * sizes["finality_certificate_bytes"],
        "ordered_output_delivery_bytes": (
            config.consumer_bundle_copies * output_bundle_bytes
        ),
    }


def verification_counts(
    system: str,
    batch_size: int,
    config: AccountingConfig,
) -> tuple[int, int]:
    if system == "2pc":
        return 4 * batch_size, 1 * batch_size
    if system == "relay":
        return 3 * batch_size, 1 * batch_size

    # Network-wide logical verification operations for one successful BFT round:
    # source attestations checked by every validator, proposal signatures,
    # two all-to-all vote phases, and
    # consumer verification of the 2f+1-signature finality certificate.
    signature_verifications = (
        config.n_validators * batch_size
        + (config.n_validators - 1)
        + 2 * config.n_validators * (config.n_validators - 1)
        + config.consumer_bundle_copies * config.quorum
    )
    # Each validator checks the upper block hash and state-root commitment for
    # every record; consumers also hash the delivered finalized bundle.
    hash_verifications = (
        2 * config.n_validators * batch_size
        + (config.n_validators - 1)
        + config.consumer_bundle_copies
    )
    if system == "sharder":
        signature_verifications += 2 * batch_size  # proof request and response
        hash_verifications += (config.merkle_depth + 1) * batch_size
    return signature_verifications, hash_verifications


def build_row(
    system: str,
    batch_size: int,
    schema: WireSizeSchema,
    config: AccountingConfig,
    sizes: dict[str, int],
) -> dict[str, Any]:
    components = empty_components()

    if system == "2pc":
        components["application_auxiliary_bytes"] = batch_size * (
            sizes["two_pc_prepare_bytes"]
            + sizes["two_pc_vote_bytes"]
            + sizes["two_pc_commit_bytes"]
            + sizes["two_pc_ack_bytes"]
        )
    elif system == "relay":
        components["application_auxiliary_bytes"] = batch_size * (
            sizes["relay_submit_bytes"]
            + sizes["relay_forward_bytes"]
            + sizes["relay_ack_bytes"]
        )
    elif system in {"coe", "sharder"}:
        components.update(lower_chain_components(batch_size, schema, config, sizes))
        if system == "sharder":
            components["proof_request_bytes"] = batch_size * sizes["proof_request_bytes"]
            components["proof_response_bytes"] = batch_size * sizes["proof_response_bytes"]
    else:
        raise ValueError(f"unsupported system: {system}")

    total_bytes = sum(components.values())
    signature_verifications, hash_verifications = verification_counts(system, batch_size, config)

    row: dict[str, Any] = {
        "accounting_type": ACCOUNTING_TYPE,
        "boundary_label": BOUNDARY_LABEL,
        "system": system,
        "batch_size": batch_size,
        "n_validators": config.n_validators,
        "f_byzantine": config.f_byzantine,
        "quorum_2f_plus_1": config.quorum,
        "merkle_depth": config.merkle_depth,
        "consumer_bundle_copies": config.consumer_bundle_copies,
    }
    row.update(components)
    row.update(
        {
            "total_bytes_per_batch": total_bytes,
            "total_bytes_per_tx": total_bytes / batch_size,
            "signature_verifications_per_batch": signature_verifications,
            "signature_verifications_per_tx": signature_verifications / batch_size,
            "hash_verifications_per_batch": hash_verifications,
            "hash_verifications_per_tx": hash_verifications / batch_size,
        }
    )
    return row


def normalized_resource_cost(
    system: str,
    physical_records: int,
    application_records: int,
    shard_count: int,
    *,
    normalized_schema: NormalizedWireSchema | None = None,
    merkle_depth: int = 20,
    fanout_copies: int | None = None,
) -> NormalizedResourceCost:
    """Compute one common-budget charge for a normalized DES release.

    The function reuses the revision wire schema, including the canonical
    signed digest record and the Tendermint-style successful-round boundary.
    Shared BFT overhead is charged once per released COE/Sharder batch;
    application-path protocols remain linear in the number of transfers.
    """

    aliases = {"baseline": "2pc", "arete": "coe"}
    normalized_system = aliases.get(system, system)
    if normalized_system not in SYSTEM_ORDER:
        raise ValueError(f"unsupported system: {system}")
    if physical_records < 0 or application_records < 0:
        raise ValueError("record counts must be non-negative")
    if physical_records == 0 and application_records == 0:
        return NormalizedResourceCost(
            physical_records=0,
            application_records=0,
            total_bytes=0,
            byte_components=empty_components(),
            signature_generations=0,
            source_candidate_signature_generations=0,
            source_attestation_signature_generations=0,
            lower_consensus_signature_generations=0,
            claim_signature_generations=0,
            signature_verifications=0,
            hash_verifications=0,
            service_units=0,
            signed_record_bytes=0,
            source_candidate_dissemination_bytes=0,
            source_candidate_dissemination_signature_verifications=0,
            source_candidate_dissemination_service_units=0,
            source_attestation_collection_bytes=0,
            source_attestation_collection_signature_verifications=0,
            source_attestation_collection_service_units=0,
            source_root_proposer_hash_operations=0,
            source_root_attester_hash_verifications=0,
            source_root_bundle_consumer_hash_verifications=0,
            source_root_hash_operations=0,
            lower_record_merkle_hash_verifications=0,
            bundle_consumer_signature_verifications=0,
            bundle_consumer_service_units=0,
            claim_proof_signature_verifications=0,
            claim_proof_hash_verifications=0,
            claim_source_output_merkle_hash_verifications=0,
            claim_lower_record_merkle_hash_verifications=0,
            claim_proof_service_units=0,
            retention_materialization_bytes=0,
            retention_materialization_signature_verifications=0,
            retention_materialization_hash_verifications=0,
            retention_materialization_service_units=0,
            bundle_source_locator_framing_bytes=0,
            shared_committee_bytes=0,
            fanout_bytes=0,
            proof_bytes=0,
        )
    if physical_records <= 0 or application_records <= 0:
        raise ValueError("non-empty releases require both record counts to be positive")

    concrete_schema = normalized_schema or NormalizedWireSchema()
    validate_normalized_wire_schema(concrete_schema)
    if merkle_depth != concrete_schema.source_burn_output_merkle_depth:
        raise ValueError(
            "normalized source burn-output proofs require protocol-fixed depth "
            f"{concrete_schema.source_burn_output_merkle_depth}"
        )
    if normalized_system in {"coe", "sharder"} and fanout_copies is None:
        raise ValueError(
            "COE/Sharder normalized accounting requires explicit fanout_copies; "
            "use distinct destination shards for the primary analysis or N for "
            "the named broadcast-all sensitivity"
        )
    config = AccountingConfig(
        n_validators=concrete_schema.committee_validators,
        f_byzantine=concrete_schema.f_byzantine,
        merkle_depth=merkle_depth,
        consumer_bundle_copies=(1 if fanout_copies is None else fanout_copies),
        batch_sizes=(1,),
    )
    validate_config(config)
    components = empty_components()
    signed_record_bytes = 0
    source_candidate_dissemination_bytes = 0
    source_candidate_signature_generations = 0
    source_attestation_signature_generations = 0
    lower_consensus_signature_generations = 0
    claim_signature_generations = 0
    source_candidate_dissemination_signature_verifications = 0
    source_candidate_dissemination_service_units = 0
    source_attestation_collection_bytes = 0
    source_attestation_collection_signature_verifications = 0
    source_attestation_collection_service_units = 0
    source_root_proposer_hash_operations = 0
    source_root_attester_hash_verifications = 0
    source_root_bundle_consumer_hash_verifications = 0
    source_root_hash_operations = 0
    lower_record_merkle_hash_verifications = 0
    bundle_consumer_signature_verifications = 0
    bundle_consumer_service_units = 0
    claim_proof_signature_verifications = 0
    claim_proof_hash_verifications = 0
    claim_source_output_merkle_hash_verifications = 0
    claim_lower_record_merkle_hash_verifications = 0
    claim_proof_service_units = 0
    retention_materialization_bytes = 0
    retention_materialization_signature_verifications = 0
    retention_materialization_hash_verifications = 0
    retention_materialization_service_units = 0
    bundle_source_locator_framing_bytes = 0
    shared_committee_bytes = 0
    fanout_bytes = 0
    proof_bytes = 0

    if normalized_system == "2pc":
        components["application_auxiliary_bytes"] = application_records * (
            concrete_schema.two_pc_prepare_bytes
            + concrete_schema.two_pc_vote_bytes
            + concrete_schema.two_pc_commit_bytes
            + concrete_schema.application_ack_bytes
        )
        signed_record_bytes = (
            application_records * concrete_schema.two_pc_prepare_bytes
        )
        signature_verifications = 4 * application_records
        signature_generations = 4 * application_records
        hash_verifications = application_records
        service_units = 4 * application_records
    elif normalized_system == "relay":
        components["application_auxiliary_bytes"] = application_records * (
            concrete_schema.relay_submit_bytes
            + concrete_schema.relay_forward_bytes
            + concrete_schema.application_ack_bytes
        )
        signed_record_bytes = (
            application_records * concrete_schema.relay_submit_bytes
        )
        signature_verifications = 3 * application_records
        signature_generations = 3 * application_records
        hash_verifications = application_records
        service_units = 3 * application_records
    else:
        if physical_records > concrete_schema.lower_record_tree_capacity:
            raise ValueError(
                "physical_records exceeds the fixed lower ordered-record tree "
                f"capacity {concrete_schema.lower_record_tree_capacity}"
            )
        lower_block_bytes = (
            concrete_schema.lower_header_bytes
            + physical_records * concrete_schema.signed_source_record_bytes
        )
        output_bundle_bytes = concrete_schema.finalized_output_bundle_bytes(
            physical_records, application_records
        )
        lower_components = {
            "digest_ingress_bytes": physical_records
            * (
                concrete_schema.message_header_bytes
                + concrete_schema.signed_source_record_bytes
            ),
            # The burn-output Merkle root is already inside the source core;
            # charging it again would double count it.
            "state_root_publication_bytes": 0,
            "bft_block_broadcast_bytes": (
                config.n_validators - 1
            )
            * lower_block_bytes,
            "bft_prevote_bytes": config.n_validators
            * (config.n_validators - 1)
            * concrete_schema.vote_bytes,
            "bft_precommit_bytes": config.n_validators
            * (config.n_validators - 1)
            * concrete_schema.vote_bytes,
            "bft_finality_certificate_bytes": (
                config.n_validators - 1
            )
            * concrete_schema.lower_finality_certificate_bytes,
            "ordered_output_delivery_bytes": config.consumer_bundle_copies
            * output_bundle_bytes,
        }
        components.update(lower_components)
        signed_record_bytes = (
            physical_records * concrete_schema.signed_source_record_bytes
        )
        source_candidate_dissemination_bytes = (
            physical_records
            * concrete_schema.source_attesters
            * concrete_schema.source_candidate_message_bytes
        )
        source_candidate_dissemination_signature_verifications = (
            physical_records * concrete_schema.source_attesters
        )
        source_candidate_dissemination_service_units = (
            physical_records * concrete_schema.source_attesters
        )
        source_attestation_collection_bytes = (
            physical_records
            * config.quorum
            * concrete_schema.source_attestation_vote_bytes
        )
        components["application_auxiliary_bytes"] = (
            source_candidate_dissemination_bytes
            + source_attestation_collection_bytes
        )
        source_attestation_collection_signature_verifications = (
            config.quorum * physical_records
        )
        source_attestation_collection_service_units = (
            config.quorum * physical_records
        )
        shared_committee_bytes = sum(
            lower_components[name]
            for name in (
                "bft_block_broadcast_bytes",
                "bft_prevote_bytes",
                "bft_precommit_bytes",
                "bft_finality_certificate_bytes",
            )
        )
        fanout_bytes = lower_components["ordered_output_delivery_bytes"]
        bundle_source_locator_framing_bytes = (
            config.consumer_bundle_copies
            * concrete_schema.bundle_source_locator_framing_bytes(
                physical_records, application_records
            )
        )
        signature_generations = (
            (1 + config.quorum) * physical_records
            + 1
            + 2 * config.n_validators
        )
        source_candidate_signature_generations = physical_records
        source_attestation_signature_generations = (
            config.quorum * physical_records
        )
        lower_consensus_signature_generations = 1 + 2 * config.n_validators
        bundle_consumer_signature_verifications = (
            config.consumer_bundle_copies
            * (
                1
                + config.quorum
                + config.quorum * physical_records
            )
        )
        signature_verifications = (
            # Every source-attester delivery verifies the candidate proposer's
            # signature before that seat considers signing the core record.
            source_candidate_dissemination_signature_verifications
            # The collector first verifies q_s individual source votes; every
            # lower-chain validator then verifies the q_s-signature list.
            + source_attestation_collection_signature_verifications
            + config.n_validators * config.quorum * physical_records
            + (config.n_validators - 1)
            + 2 * config.n_validators * (config.n_validators - 1)
            + bundle_consumer_signature_verifications
        )
        hash_verifications = (
            2 * config.n_validators * physical_records
            + (config.n_validators - 1)
            + config.consumer_bundle_copies
        )
        # The proposer and every lower validator construct/reconstruct the
        # fixed-capacity padded ordered-record tree.  Each destination-routed
        # full-object bundle consumer does the same once per delivered bundle.
        # Empty-leaf hashing is a reusable domain constant, so a build charges
        # P canonical typed-leaf hashes plus M_L-1 internal-node hashes.
        lower_tree_build_hashes = (
            physical_records
            + concrete_schema.lower_record_tree_capacity
            - 1
        )
        lower_record_merkle_hash_verifications = (
            config.n_validators + config.consumer_bundle_copies
        ) * lower_tree_build_hashes
        hash_verifications += lower_record_merkle_hash_verifications
        # Canonical source-root builder: start from the precomputed EMPTY root,
        # insert occupied outputs in increasing slot order, and charge one leaf
        # plus all 20 ancestors for each insertion.  We deliberately take no
        # cross-insertion hash-reuse credit, making every construction exactly
        # 21*A hash operations independent of the occupied-slot pattern.
        source_hashes_per_output = (
            concrete_schema.source_burn_output_merkle_depth + 1
        )
        source_root_proposer_hash_operations = (
            source_hashes_per_output * application_records
        )
        source_root_attester_hash_verifications = (
            concrete_schema.source_attesters
            * source_hashes_per_output
            * application_records
        )
        source_root_bundle_consumer_hash_verifications = (
            config.consumer_bundle_copies
            * source_hashes_per_output
            * application_records
        )
        source_root_hash_operations = (
            source_root_proposer_hash_operations
            + source_root_attester_hash_verifications
            + source_root_bundle_consumer_hash_verifications
        )
        hash_verifications += source_root_hash_operations
        # Logical non-cryptographic message/record processing operations.
        bundle_consumer_service_units = (
            config.consumer_bundle_copies
            * (physical_records + application_records + 2)
        )
        service_units = (
            source_candidate_dissemination_service_units
            + source_attestation_collection_service_units
            + physical_records  # signed ingress records accepted
            + config.n_validators * physical_records  # proposal records parsed
            + (config.n_validators - 1)  # proposal deliveries
            + 2 * config.n_validators * (config.n_validators - 1)  # votes
            + (config.n_validators - 1)  # finality-certificate deliveries
            + bundle_consumer_service_units
        )
        if normalized_system == "sharder":
            retention_materialization_bytes = (
                concrete_schema.quorum
                * physical_records
                * concrete_schema.retention_materialization_wire_bytes_per_record_copy
            )
            components["retention_materialization_bytes"] = (
                retention_materialization_bytes
            )
            retention_materialization_signature_verifications = (
                concrete_schema.quorum
                * physical_records
                * concrete_schema.retention_materialization_signature_verifications_per_record_copy
            )
            retention_materialization_hash_verifications = (
                concrete_schema.quorum
                * physical_records
                * concrete_schema.retention_materialization_hash_verifications_per_record_copy
            )
            # One logical framed-material delivery/parse per signer and record.
            retention_materialization_service_units = (
                concrete_schema.quorum * physical_records
            )
            signature_verifications += (
                retention_materialization_signature_verifications
            )
            hash_verifications += retention_materialization_hash_verifications
            service_units += retention_materialization_service_units
            components["proof_request_bytes"] = (
                application_records
                * concrete_schema.proof_request_signed_total_bytes
            )
            components["proof_response_bytes"] = (
                application_records
                * concrete_schema.proof_response_bytes(config.merkle_depth)
            )
            proof_bytes = (
                components["proof_request_bytes"]
                + components["proof_response_bytes"]
            )
            claim_proof_signature_verifications = (
                2 * config.quorum + 3
            ) * application_records
            claim_source_output_merkle_hash_verifications = (
                concrete_schema.source_burn_output_merkle_depth + 1
            ) * application_records
            claim_lower_record_merkle_hash_verifications = (
                concrete_schema.lower_record_merkle_depth + 1
            ) * application_records
            claim_proof_hash_verifications = (
                claim_source_output_merkle_hash_verifications
                + claim_lower_record_merkle_hash_verifications
            )
            claim_proof_service_units = 2 * application_records
            signature_generations += 2 * application_records
            claim_signature_generations = 2 * application_records
            signature_verifications += claim_proof_signature_verifications
            hash_verifications += claim_proof_hash_verifications
            service_units += claim_proof_service_units

    return NormalizedResourceCost(
        physical_records=physical_records,
        application_records=application_records,
        total_bytes=sum(components.values()),
        byte_components=dict(components),
        signature_generations=signature_generations,
        source_candidate_signature_generations=(
            source_candidate_signature_generations
        ),
        source_attestation_signature_generations=(
            source_attestation_signature_generations
        ),
        lower_consensus_signature_generations=(
            lower_consensus_signature_generations
        ),
        claim_signature_generations=claim_signature_generations,
        signature_verifications=signature_verifications,
        hash_verifications=hash_verifications,
        service_units=service_units,
        signed_record_bytes=signed_record_bytes,
        source_candidate_dissemination_bytes=(
            source_candidate_dissemination_bytes
        ),
        source_candidate_dissemination_signature_verifications=(
            source_candidate_dissemination_signature_verifications
        ),
        source_candidate_dissemination_service_units=(
            source_candidate_dissemination_service_units
        ),
        source_attestation_collection_bytes=source_attestation_collection_bytes,
        source_attestation_collection_signature_verifications=(
            source_attestation_collection_signature_verifications
        ),
        source_attestation_collection_service_units=(
            source_attestation_collection_service_units
        ),
        source_root_proposer_hash_operations=source_root_proposer_hash_operations,
        source_root_attester_hash_verifications=(
            source_root_attester_hash_verifications
        ),
        source_root_bundle_consumer_hash_verifications=(
            source_root_bundle_consumer_hash_verifications
        ),
        source_root_hash_operations=source_root_hash_operations,
        lower_record_merkle_hash_verifications=(
            lower_record_merkle_hash_verifications
        ),
        bundle_consumer_signature_verifications=(
            bundle_consumer_signature_verifications
        ),
        bundle_consumer_service_units=bundle_consumer_service_units,
        claim_proof_signature_verifications=(
            claim_proof_signature_verifications
        ),
        claim_proof_hash_verifications=claim_proof_hash_verifications,
        claim_source_output_merkle_hash_verifications=(
            claim_source_output_merkle_hash_verifications
        ),
        claim_lower_record_merkle_hash_verifications=(
            claim_lower_record_merkle_hash_verifications
        ),
        claim_proof_service_units=claim_proof_service_units,
        retention_materialization_bytes=retention_materialization_bytes,
        retention_materialization_signature_verifications=(
            retention_materialization_signature_verifications
        ),
        retention_materialization_hash_verifications=(
            retention_materialization_hash_verifications
        ),
        retention_materialization_service_units=(
            retention_materialization_service_units
        ),
        bundle_source_locator_framing_bytes=bundle_source_locator_framing_bytes,
        shared_committee_bytes=shared_committee_bytes,
        fanout_bytes=fanout_bytes,
        proof_bytes=proof_bytes,
    )


def build_rows(
    schema: WireSizeSchema,
    config: AccountingConfig,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    sizes = derived_wire_sizes(schema, config)
    rows = [
        build_row(system, batch_size, schema, config, sizes)
        for batch_size in config.batch_sizes
        for system in SYSTEM_ORDER
    ]
    return rows, sizes


def write_csv(rows: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def portable_output_path(path: Path) -> str:
    """Prefer a repository-relative metadata path, but allow external outputs."""

    try:
        return str(path.relative_to(REPO_ROOT))
    except ValueError:
        return str(path)


def apply_publication_style() -> None:
    plt.rcParams["font.family"] = "sans-serif"
    plt.rcParams["font.sans-serif"] = ["Arial", "DejaVu Sans", "Liberation Sans"]
    plt.rcParams["svg.fonttype"] = "none"
    plt.rcParams["pdf.fonttype"] = 42
    plt.rcParams["font.size"] = 7
    plt.rcParams["axes.labelsize"] = 7
    plt.rcParams["axes.titlesize"] = 8
    plt.rcParams["xtick.labelsize"] = 6.5
    plt.rcParams["ytick.labelsize"] = 6.5
    plt.rcParams["legend.fontsize"] = 6.2
    plt.rcParams["axes.linewidth"] = 0.8
    plt.rcParams["axes.spines.right"] = False
    plt.rcParams["axes.spines.top"] = False
    plt.rcParams["legend.frameon"] = False


SYSTEM_LABELS = {"2pc": "2PC", "relay": "Relay", "coe": "COE", "sharder": "Sharder"}
SYSTEM_COLORS = {
    "2pc": "#484878",
    "relay": "#7884B4",
    "coe": "#42949E",
    "sharder": "#B64342",
}
SYSTEM_MARKERS = {"2pc": "o", "relay": "s", "coe": "^", "sharder": "D"}

PLOT_COMPONENTS = (
    ("Application / auxiliary", ("application_auxiliary_bytes",), "#606060"),
    (
        "Record ingress + state root",
        ("digest_ingress_bytes", "state_root_publication_bytes"),
        "#B4C0E4",
    ),
    ("BFT block broadcast", ("bft_block_broadcast_bytes",), "#8BCF8B"),
    ("BFT prevote + precommit", ("bft_prevote_bytes", "bft_precommit_bytes"), "#AADCA9"),
    ("BFT finality certificate", ("bft_finality_certificate_bytes",), "#9A4D8E"),
    ("Finalized-output delivery", ("ordered_output_delivery_bytes",), "#E9A6A1"),
    ("Proof request + response", ("proof_request_bytes", "proof_response_bytes"), "#F0C0CC"),
    ("Retention materialization", ("retention_materialization_bytes",), "#C7A6D8"),
)


def add_panel_label(ax: plt.Axes, label: str) -> None:
    ax.text(
        -0.12,
        1.03,
        label,
        transform=ax.transAxes,
        fontsize=8,
        fontweight="bold",
        ha="left",
        va="bottom",
    )


def plot_results(rows: list[dict[str, Any]], base_path: Path) -> list[Path]:
    apply_publication_style()
    available_batches = sorted({int(row["batch_size"]) for row in rows})
    fig = plt.figure(figsize=(7.2, 3.35))
    grid = fig.add_gridspec(1, 3, width_ratios=(1.55, 1.0, 1.0), wspace=0.42)
    axes = [fig.add_subplot(grid[0, index]) for index in range(3)]
    trend_ax, batch_one_ax, batch_large_ax = axes

    for system in SYSTEM_ORDER:
        system_rows = sorted(
            (row for row in rows if row["system"] == system),
            key=lambda row: int(row["batch_size"]),
        )
        x = [int(row["batch_size"]) for row in system_rows]
        y = [float(row["total_bytes_per_tx"]) / 1024.0 for row in system_rows]
        trend_ax.plot(
            x,
            y,
            label=SYSTEM_LABELS[system],
            color=SYSTEM_COLORS[system],
            marker=SYSTEM_MARKERS[system],
            markersize=4.2,
            linewidth=1.7,
        )

    trend_ax.set_xscale("log", base=2)
    trend_ax.set_yscale("log")
    trend_ax.set_xticks(available_batches)
    trend_ax.set_xticklabels([str(item) for item in available_batches])
    trend_ax.set_xlabel("Ordered records per finalized batch")
    trend_ax.set_ylabel("Analytical wire bytes / record (KiB)")
    trend_ax.set_title("Batching amortizes shared BFT traffic", pad=6)
    trend_ax.grid(True, which="both", axis="y", color="#D8D8D8", linewidth=0.6, alpha=0.7)
    trend_ax.legend(loc="upper right", handlelength=1.8)
    trend_ax.text(
        0.02,
        0.12,
        "Analytical model; no CI\n2PC/Relay: application path only",
        transform=trend_ax.transAxes,
        color="#606060",
        fontsize=6,
        ha="left",
        va="bottom",
    )

    large_batch = max(available_batches)

    def draw_stacked(ax: plt.Axes, batch_size: int, title: str) -> None:
        batch_rows = {
            str(row["system"]): row
            for row in rows
            if int(row["batch_size"]) == batch_size
        }
        x_positions = list(range(len(SYSTEM_ORDER)))
        bottoms = [0.0] * len(SYSTEM_ORDER)
        for _, fields_for_component, color in PLOT_COMPONENTS:
            values = [
                sum(float(batch_rows[system][field]) for field in fields_for_component)
                / batch_size
                / 1024.0
                for system in SYSTEM_ORDER
            ]
            ax.bar(
                x_positions,
                values,
                width=0.72,
                bottom=bottoms,
                color=color,
                edgecolor="white",
                linewidth=0.35,
            )
            bottoms = [bottom + value for bottom, value in zip(bottoms, values)]
        ax.set_xticks(x_positions)
        ax.set_xticklabels([SYSTEM_LABELS[system] for system in SYSTEM_ORDER], rotation=28, ha="right")
        ax.set_title(title, pad=6)
        ax.grid(True, axis="y", color="#D8D8D8", linewidth=0.6, alpha=0.7)
        ax.set_axisbelow(True)

    draw_stacked(batch_one_ax, min(available_batches), f"Composition at batch = {min(available_batches)}")
    draw_stacked(batch_large_ax, large_batch, f"Composition at batch = {large_batch}")
    batch_one_ax.set_ylabel("Analytical wire bytes / record (KiB)")

    for label, ax in zip(("a", "b", "c"), axes):
        add_panel_label(ax, label)

    component_handles = [
        Patch(facecolor=color, edgecolor="none", label=label)
        for label, _, color in PLOT_COMPONENTS
    ]
    fig.legend(
        handles=component_handles,
        loc="lower center",
        bbox_to_anchor=(0.5, -0.02),
        ncol=4,
        columnspacing=1.2,
        handletextpad=0.45,
    )
    fig.subplots_adjust(left=0.075, right=0.995, top=0.91, bottom=0.27)

    saved: list[Path] = []
    for suffix in ("png", "svg", "pdf"):
        path = base_path.with_suffix(f".{suffix}")
        save_args: dict[str, Any] = {"bbox_inches": "tight"}
        if suffix == "png":
            save_args["dpi"] = 600
        fig.savefig(path, **save_args)
        saved.append(path)
    plt.close(fig)
    return saved


def build_metadata(
    schema: WireSizeSchema,
    config: AccountingConfig,
    sizes: dict[str, int],
    csv_path: Path,
    figure_paths: list[Path],
) -> dict[str, Any]:
    return {
        "script": "scripts/revision_accounting.py",
        "generated_at_local": datetime.now().isoformat(timespec="seconds"),
        "accounting_type": ACCOUNTING_TYPE,
        "statistics": "CI-free deterministic sensitivity; no random sampling or measured traces.",
        "boundary": {
            "label": BOUNDARY_LABEL,
            "included": [
                "2PC signed prepare, vote, commit, and acknowledgement messages",
                "Relay signed submit, forward, and acknowledgement messages",
                "COE and Sharder signed record ingress including state-root publication",
                "One compact 2f_s+1 source-checkpoint/availability attestation in every lower-chain proposal record, normalized to a 64-byte aggregate encoding",
                "Matched Tendermint-style proposal, prevote, precommit, and finality-certificate traffic for COE and Sharder",
                "One batched finalized-output bundle per configured consumer copy",
                "Sharder signed proof request and Merkle proof response",
                "Logical network-wide signature and hash verification-operation counts",
            ],
            "excluded": [
                "TCP/IP, TLS, Ethernet, and transport framing",
                "gossip retransmission or topology-dependent duplicate delivery",
                "failed BFT rounds, timeouts, and view-change traffic",
                "upper-chain block dissemination and transaction payload bytes",
                "persistent storage, memory, and measured CPU time",
                "cryptographic key setup and certificate revocation",
            ],
            "broadcast_interpretation": "Broadcasting x bytes to k recipients contributes k*x logical unicast-equivalent bytes.",
            "batch_definition": "Number of cross-shard coordination records finalized in one lower-chain block.",
            "consumer_bundle_assumption": "Each configured copy carries one finality certificate plus all ordered records in the batch.",
        },
        "config": {
            **asdict(config),
            "batch_sizes": list(config.batch_sizes),
            "quorum_2f_plus_1": config.quorum,
            "source_attestation_threshold": "at least 2f_s+1 signatures from an authenticated n_s=3f_s+1 source-attester set",
            "source_attestation_encoding": "one compact aggregate normalized to signature_bytes=64; parameterized accounting assumption, not a fixed signature scheme",
        },
        "wire_size_schema_bytes": asdict(schema),
        "derived_wire_sizes_bytes": sizes,
        "formulas": {
            "tendermint_successful_round": "(n-1)*|B| + 2*n*(n-1)*b_vote + (n-1)*|FC_h|",
            "lower_block": "lower_block_header + batch_size*(digest_core + state_root + availability_attestation)",
            "finality_certificate": "fixed_fields + ceil(n/8) bitmap + (2f+1)*(validator_id + signature)",
            "sharder_merkle_path": "merkle_depth*hash_bytes",
            "coe_signature_verifications": "n*batch_size source-attestation checks + (n-1) proposal checks + 2*n*(n-1) vote checks + consumer_copies*(2f+1)",
            "coe_hash_verifications": "2*n*batch_size + (n-1) + consumer_copies",
            "sharder_verification_increment": "2*batch_size signatures + (merkle_depth+1)*batch_size hashes",
            "2pc_verifications": "4*batch_size signatures + batch_size hashes",
            "relay_verifications": "3*batch_size signatures + batch_size hashes",
            "normalization": "component_bytes_per_record = component_bytes_per_batch / batch_size",
        },
        "system_boundaries": {
            "2pc": "application/auxiliary messages only; no lower-chain BFT service",
            "relay": "application/auxiliary relayer messages only; no lower-chain BFT service",
            "coe": "record ingress + matched Tendermint ordering + finalized certificate/output delivery",
            "sharder": "record ingress + matched Tendermint ordering + finalized output delivery + proof request/response",
        },
        "output_files": {
            "csv": portable_output_path(csv_path),
            "figures": [portable_output_path(path) for path in figure_paths],
        },
    }


def main() -> None:
    args = parse_args()
    schema = load_schema(args.schema_json)
    config = AccountingConfig(
        n_validators=args.n,
        f_byzantine=args.f,
        merkle_depth=args.merkle_depth,
        consumer_bundle_copies=args.consumer_bundle_copies,
        batch_sizes=tuple(args.batch_sizes),
    )
    validate_config(config)

    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    tag = args.tag or datetime.now().strftime("%Y%m%d_%H%M%S")
    base_path = output_dir / f"revision_wire_accounting_{tag}"
    csv_path = base_path.with_suffix(".csv")
    json_path = base_path.with_suffix(".json")

    rows, sizes = build_rows(schema, config)
    write_csv(rows, csv_path)
    figure_paths = plot_results(rows, base_path)
    metadata = build_metadata(schema, config, sizes, csv_path, figure_paths)
    with json_path.open("w", encoding="utf-8") as handle:
        json.dump(metadata, handle, indent=2, ensure_ascii=False)

    print(f"Accounting type: {ACCOUNTING_TYPE}")
    print(f"CSV: {csv_path}")
    print(f"Metadata: {json_path}")
    for figure_path in figure_paths:
        print(f"Figure: {figure_path}")


if __name__ == "__main__":
    main()
