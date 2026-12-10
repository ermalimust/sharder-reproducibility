"""
Lightweight local prototype for the Sharder project.

Scope
-----
- Main study: normal-case path only.
- This script launches, for each experiment case:
  1) N local shard nodes;
  2) one lower-chain ordering node;
  3) a client-side load generator.
- Each shard node runs a simplified PoW / Block-DAG producer with effective
  block interval T_u / w.
- The lower chain periodically orders source-block digests and assigns a
  globally visible version number.
- Cross-shard transfers follow an executable Burn & Claim path:
  source burn -> source certification -> lower-chain ordering/finality ->
  claimant request -> provider proof response -> destination verification ->
  reservation -> atomic destination-block claim.
- Lower-chain proposer selection is abstracted by a VRF-style ticket:
  successful shard miners in the current lower-chain window announce tickets,
  and the ordering node selects the minimum ticket as the round proposer.

Implementation choice
---------------------
- Each experiment case uses local queue-based node threads, not a full
  network stack.
- Inter-node communication delay is emulated by delayed local delivery.
- Sharder cases use one durable JSON state document per shard and one durable
  lower-chain document. Every state-changing shard block commits its source and
  destination components with one atomic file replacement; the lower document
  atomically retains finalized ordering/version and epoch-transition recovery
  state. The temporary directory is measured and then removed after each result
  row is captured.
- Independent experiment cases support parallel execution through
  ProcessPoolExecutor.
- This is a minimal prototype / emulator intended to complement the DES,
  not a replacement for a full deployment benchmark.

Outputs
-------
- One per-run CSV under results/prototype/
- One aggregated CSV under results/prototype/
- One JSON metadata file under results/prototype/
- One merged prototype-vs-DES CSV when a DES aggregated CSV is available

Suggested run command from the 03_experiments directory:
    python code/sharder_prototype.py
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import heapq
import json
import math
import os
import platform
import queue
import random
import sys
import tempfile
import threading
import time
import tracemalloc
import traceback
from collections import deque
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import numpy as np


REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_PROTOTYPE_DIR = REPO_ROOT / "results" / "prototype"
RESULTS_RUNS_DIR = REPO_ROOT / "results" / "runs"
REVIEWER_DIRECTED_EMULATOR_SUITE = (
    "reviewer_directed_emulator_resource_validation"
)


def stable_hash_hex(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def half_open_periodic_deadline_count(
    horizon_sim_sec: float,
    interval_sim_sec: float,
) -> int:
    """Count positive periodic deadlines in ``[0, horizon_sim_sec)``."""
    if (
        not math.isfinite(horizon_sim_sec)
        or horizon_sim_sec < 0.0
        or not math.isfinite(interval_sim_sec)
        or interval_sim_sec <= 0.0
    ):
        raise ValueError("Periodic horizon/interval must be finite and nonnegative/positive.")
    quotient = horizon_sim_sec / interval_sim_sec
    nearest_integer = round(quotient)
    if math.isclose(
        quotient,
        float(nearest_integer),
        rel_tol=0.0,
        abs_tol=1e-12 * max(1.0, abs(quotient)),
    ):
        quotient = float(nearest_integer)
    return max(0, math.ceil(quotient) - 1)


def shard_block_schedule_snapshot(
    case: "RunCase",
    shard_heights: list[int],
    stop_catchup_counts: list[int] | None = None,
) -> dict[str, int]:
    """Reconcile post-join shard heights with the half-open block schedule."""
    if len(shard_heights) != case.N or any(
        type(height) is not int or height < 0 for height in shard_heights
    ):
        raise ValueError("Shard heights must contain N nonnegative integers.")
    if stop_catchup_counts is None:
        stop_catchup_counts = [0] * case.N
    if len(stop_catchup_counts) != case.N or any(
        type(count) is not int or count < 0 for count in stop_catchup_counts
    ):
        raise ValueError("Post-horizon counts must contain N nonnegative integers.")

    total_horizon = case.warmup_sec + case.measure_sec + case.drain_sec
    block_interval = case.T_u / case.w
    nominal_per_shard = half_open_periodic_deadline_count(
        total_horizon,
        block_interval,
    )
    scheduled = nominal_per_shard * case.N
    executed = sum(min(height, nominal_per_shard) for height in shard_heights)
    shortfall = sum(max(nominal_per_shard - height, 0) for height in shard_heights)
    terminal_excess = sum(max(height - nominal_per_shard, 0) for height in shard_heights)
    total_height = sum(shard_heights)
    if any(
        catchup > min(height, nominal_per_shard)
        for height, catchup in zip(shard_heights, stop_catchup_counts)
    ):
        raise ValueError("Post-horizon completions must be a subset of executed interior slots.")
    if executed != scheduled - shortfall:
        raise AssertionError("Interior shard-block reconciliation is inconsistent.")
    if total_height != scheduled - shortfall + terminal_excess:
        raise AssertionError("Total shard height does not reconcile with S/E counters.")

    return {
        "shard_block_nominal_per_shard": nominal_per_shard,
        "shard_block_interior_scheduled_count": scheduled,
        "shard_block_interior_executed_count": executed,
        "shard_block_interior_shortfall_count": shortfall,
        "shard_block_terminal_excess_count": terminal_excess,
        "shard_block_height_min": min(shard_heights, default=0),
        "shard_block_height_max": max(shard_heights, default=0),
        "shard_block_stop_catchup_count": sum(stop_catchup_counts),
        "shard_block_stop_catchup_max_per_shard": max(
            stop_catchup_counts,
            default=0,
        ),
    }


STUDENT_T_975: dict[int, float] = {
    1: 12.7062047364,
    2: 4.3026527297,
    3: 3.1824463053,
    4: 2.7764451052,
    5: 2.5705818356,
    6: 2.4469118488,
    7: 2.3646242510,
    8: 2.3060041350,
    9: 2.2621571629,
    10: 2.2281388520,
    11: 2.2009851601,
    12: 2.1788128297,
    13: 2.1603686565,
    14: 2.1447866879,
    15: 2.1314495456,
    16: 2.1199052992,
    17: 2.1098155778,
    18: 2.1009220402,
    19: 2.0930240544,
    20: 2.0859634473,
    21: 2.0796138447,
    22: 2.0738730679,
    23: 2.0686576104,
    24: 2.0638985616,
    25: 2.0595385528,
    26: 2.0555294386,
    27: 2.0518305165,
    28: 2.0484071418,
    29: 2.0452296421,
    30: 2.0422724563,
}


def student_t_critical_975(df: int) -> float:
    """Return the two-sided 95% Student-t critical value."""
    if df < 1:
        raise ValueError("Student-t degrees of freedom must be positive.")
    if df in STUDENT_T_975:
        return STUDENT_T_975[df]

    # Cornish-Fisher expansion around the standard-normal 0.975 quantile.
    z = 1.959963984540054
    degrees = float(df)
    return (
        z
        + (z**3 + z) / (4.0 * degrees)
        + (5.0 * z**5 + 16.0 * z**3 + 3.0 * z) / (96.0 * degrees**2)
        + (3.0 * z**7 + 19.0 * z**5 + 17.0 * z**3 - 15.0 * z)
        / (384.0 * degrees**3)
    )


def total_physical_memory_bytes() -> int | None:
    """Return installed physical memory on Windows without adding psutil."""
    if os.name != "nt":
        return None
    try:
        import ctypes

        class MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = MemoryStatusEx()
        status.dwLength = ctypes.sizeof(MemoryStatusEx)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return int(status.ullTotalPhys)
    except (AttributeError, OSError, ValueError):
        return None
    return None


def physical_cpu_count() -> int | None:
    """Count physical processor-core records on Windows without psutil."""
    if os.name != "nt":
        return None
    try:
        import ctypes

        relation_processor_core = 0
        returned_length = ctypes.c_ulong(0)
        kernel32 = ctypes.windll.kernel32
        kernel32.GetLogicalProcessorInformationEx(
            relation_processor_core, None, ctypes.byref(returned_length)
        )
        if returned_length.value <= 0:
            return None
        buffer = ctypes.create_string_buffer(returned_length.value)
        if not kernel32.GetLogicalProcessorInformationEx(
            relation_processor_core, buffer, ctypes.byref(returned_length)
        ):
            return None

        count = 0
        offset = 0
        while offset + 8 <= returned_length.value:
            relationship = ctypes.c_ulong.from_buffer(buffer, offset).value
            record_size = ctypes.c_ulong.from_buffer(buffer, offset + 4).value
            if record_size < 8 or offset + record_size > returned_length.value:
                return None
            if relationship == relation_processor_core:
                count += 1
            offset += record_size
        return count or None
    except (AttributeError, OSError, ValueError):
        return None


def environment_metadata() -> dict[str, Any]:
    detected_physical_cpu_count = physical_cpu_count()
    return {
        "host": {
            "hostname": platform.node(),
            "machine": platform.machine(),
            "processor": platform.processor(),
            "processor_identifier": os.environ.get("PROCESSOR_IDENTIFIER"),
            "logical_cpu_count": os.cpu_count(),
            "physical_cpu_count": detected_physical_cpu_count,
            "physical_cpu_count_note": (
                "Windows processor-core records via GetLogicalProcessorInformationEx"
                if detected_physical_cpu_count is not None
                else "unavailable without a platform-specific fallback"
            ),
            "total_physical_memory_bytes": total_physical_memory_bytes(),
        },
        "operating_system": {
            "platform": platform.platform(),
            "system": platform.system(),
            "release": platform.release(),
            "version": platform.version(),
        },
        "python": {
            "version": sys.version,
            "implementation": platform.python_implementation(),
            "executable": sys.executable,
            "numpy_version": np.__version__,
        },
        "cpu_affinity": "not pinned; placement is controlled by the OS scheduler",
    }


def vrf_score(seed: int, round_index: int, miner_id: str, block_hash: str) -> float:
    digest = hashlib.sha256(
        f"{seed}|{round_index}|{miner_id}|{block_hash}".encode("utf-8")
    ).digest()
    return int.from_bytes(digest[:8], "big") / float(2**64)


ClaimKey = str
HashWitness = tuple[str, ...]
MOCK_COMMITTEE_SIZE = 16
MOCK_COMMITTEE_F = 5
MOCK_COMMITTEE_QUORUM = 2 * MOCK_COMMITTEE_F + 1
MOCK_SIGNER_BITMAP_BYTES = 2


def canonical_json(payload: Any) -> str:
    """Return the deterministic encoding used by emulator commitments."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def commitment_hash(domain: str, payload: Any) -> str:
    return stable_hash_hex(f"{domain}|{canonical_json(payload)}")


@dataclass(frozen=True)
class MockSignerAttestation:
    """Decoded signer-list entry; ``signature`` is a deterministic mock hash."""

    seat: int
    signer_id: str
    signature: str


@dataclass(frozen=True)
class MockQuorumCertificate:
    """Immutable structural stand-in for a bitmap plus ordinary signatures."""

    role: str
    epoch: int
    committee_id: str
    signer_bitmap: str
    signatures: tuple[MockSignerAttestation, ...]

    def binding_payload(self) -> dict[str, Any]:
        return {
            "role": self.role,
            "epoch": self.epoch,
            "committee_id": self.committee_id,
            "signer_bitmap": self.signer_bitmap,
            "signatures": [
                {
                    "seat": item.seat,
                    "signer_id": item.signer_id,
                    "signature": item.signature,
                }
                for item in self.signatures
            ],
        }


def mock_quorum_certificate_to_payload(
    certificate: MockQuorumCertificate,
) -> dict[str, Any]:
    if not isinstance(certificate, MockQuorumCertificate):
        raise ValueError("Mock quorum certificate object is malformed.")
    return certificate.binding_payload()


def mock_quorum_certificate_from_payload(
    payload: Any,
) -> MockQuorumCertificate:
    if isinstance(payload, MockQuorumCertificate):
        return payload
    if not isinstance(payload, dict) or set(payload) != {
        "role",
        "epoch",
        "committee_id",
        "signer_bitmap",
        "signatures",
    }:
        raise ValueError("Mock quorum certificate payload is malformed.")
    signatures_payload = payload["signatures"]
    if not isinstance(signatures_payload, (list, tuple)):
        raise ValueError("Mock quorum certificate signer list is malformed.")
    signatures: list[MockSignerAttestation] = []
    for item in signatures_payload:
        if not isinstance(item, dict) or set(item) != {
            "seat",
            "signer_id",
            "signature",
        }:
            raise ValueError("Mock signer attestation payload is malformed.")
        if (
            type(item["seat"]) is not int
            or not isinstance(item["signer_id"], str)
            or not isinstance(item["signature"], str)
        ):
            raise ValueError("Mock signer attestation fields are malformed.")
        signatures.append(
            MockSignerAttestation(
                seat=item["seat"],
                signer_id=item["signer_id"],
                signature=item["signature"],
            )
        )
    if (
        not isinstance(payload["role"], str)
        or type(payload["epoch"]) is not int
        or not isinstance(payload["committee_id"], str)
        or not isinstance(payload["signer_bitmap"], str)
    ):
        raise ValueError("Mock quorum certificate context is malformed.")
    return MockQuorumCertificate(
        role=payload["role"],
        epoch=payload["epoch"],
        committee_id=payload["committee_id"],
        signer_bitmap=payload["signer_bitmap"],
        signatures=tuple(signatures),
    )


def build_mock_source_committee_id(epoch: int, source_shard: int) -> str:
    return commitment_hash(
        "source-attester-committee-v1",
        {
            "epoch": epoch,
            "source_shard": source_shard,
            "committee_size": MOCK_COMMITTEE_SIZE,
        },
    )


def build_mock_lower_committee_id(epoch: int) -> str:
    return commitment_hash(
        "lower-finality-committee-v1",
        {"epoch": epoch, "committee_size": MOCK_COMMITTEE_SIZE},
    )


def mock_committee_roster(committee_id: str) -> tuple[str, ...]:
    if not is_sha256_hex(committee_id):
        raise ValueError("Mock committee identifier is malformed.")
    return tuple(
        commitment_hash(
            "mock-committee-member-v1",
            {"committee_id": committee_id, "seat": seat},
        )
        for seat in range(MOCK_COMMITTEE_SIZE)
    )


def build_mock_quorum_certificate(
    *,
    role: str,
    epoch: int,
    committee_id: str,
    message_digest: str,
) -> MockQuorumCertificate:
    if (
        not role
        or epoch <= 0
        or not is_sha256_hex(committee_id)
        or not is_sha256_hex(message_digest)
    ):
        raise ValueError("Mock quorum certificate input is malformed.")
    roster = mock_committee_roster(committee_id)
    seats = tuple(range(MOCK_COMMITTEE_QUORUM))
    bitmap_value = sum(1 << seat for seat in seats)
    signer_bitmap = bitmap_value.to_bytes(
        MOCK_SIGNER_BITMAP_BYTES,
        "big",
    ).hex()
    signatures = tuple(
        MockSignerAttestation(
            seat=seat,
            signer_id=roster[seat],
            signature=commitment_hash(
                "mock-ordinary-signature-v1",
                {
                    "role": role,
                    "epoch": epoch,
                    "committee_id": committee_id,
                    "message_digest": message_digest,
                    "seat": seat,
                    "signer_id": roster[seat],
                },
            ),
        )
        for seat in seats
    )
    return MockQuorumCertificate(
        role=role,
        epoch=epoch,
        committee_id=committee_id,
        signer_bitmap=signer_bitmap,
        signatures=signatures,
    )


def validate_mock_quorum_certificate(
    certificate: Any,
    *,
    role: str,
    epoch: int,
    committee_id: str,
    message_digest: str,
) -> bool:
    """Check bitmap/list/quorum/roster plus every deterministic mock signature."""
    try:
        candidate = mock_quorum_certificate_from_payload(certificate)
    except ValueError:
        return False
    if (
        candidate.role != role
        or candidate.epoch != epoch
        or candidate.committee_id != committee_id
        or epoch <= 0
        or not is_sha256_hex(committee_id)
        or not is_sha256_hex(message_digest)
        or len(candidate.signer_bitmap) != MOCK_SIGNER_BITMAP_BYTES * 2
    ):
        return False
    try:
        bitmap_value = int(candidate.signer_bitmap, 16)
    except ValueError:
        return False
    if (
        bitmap_value >= 1 << MOCK_COMMITTEE_SIZE
        or candidate.signer_bitmap
        != bitmap_value.to_bytes(MOCK_SIGNER_BITMAP_BYTES, "big").hex()
    ):
        return False
    bitmap_seats = tuple(
        seat
        for seat in range(MOCK_COMMITTEE_SIZE)
        if bitmap_value & (1 << seat)
    )
    attestation_seats = tuple(item.seat for item in candidate.signatures)
    if (
        len(bitmap_seats) != MOCK_COMMITTEE_QUORUM
        or len(candidate.signatures) != MOCK_COMMITTEE_QUORUM
        or attestation_seats != bitmap_seats
        or len(set(attestation_seats)) != len(attestation_seats)
    ):
        return False
    roster = mock_committee_roster(committee_id)
    for item in candidate.signatures:
        if (
            not 0 <= item.seat < MOCK_COMMITTEE_SIZE
            or item.signer_id != roster[item.seat]
            or not is_sha256_hex(item.signature)
            or item.signature
            != commitment_hash(
                "mock-ordinary-signature-v1",
                {
                    "role": role,
                    "epoch": epoch,
                    "committee_id": committee_id,
                    "message_digest": message_digest,
                    "seat": item.seat,
                    "signer_id": item.signer_id,
                },
            )
        ):
            return False
    return True


def build_shard_publication_id(
    source_shard: int,
    block_height: int,
    block_hash: str,
) -> str:
    return commitment_hash(
        "shard-block-publication-v1",
        {
            "source_shard": source_shard,
            "block_height": block_height,
            "block_hash": block_hash,
        },
    )


def claim_request_locator_payload(
    *,
    source_shard: int,
    source_checkpoint_height: int,
    source_tx_index: int,
    output_index: int,
    claim_key: ClaimKey,
    destination_shard: int,
) -> dict[str, Any]:
    """Return the signed 68-byte-locator semantics plus header destination."""
    source_output_leaf_slot(source_tx_index, output_index)
    if (
        type(source_shard) is not int
        or type(source_checkpoint_height) is not int
        or type(destination_shard) is not int
        or not 0 <= source_shard < 2**32
        or not 0 < source_checkpoint_height < 2**64
        or not 0 <= destination_shard < 2**32
        or source_shard == destination_shard
        or not is_sha256_hex(claim_key)
    ):
        raise ValueError("Claim-request locator is outside its wire profile.")
    return {
        "source_shard": source_shard,
        "source_checkpoint_height": source_checkpoint_height,
        "source_tx_index": source_tx_index,
        "output_index": output_index,
        "claim_key": claim_key,
        # Destination/type/domain are carried by the signed message header in
        # the 68-byte request core and are still bound by the mock authenticator.
        "destination_shard": destination_shard,
    }


CLAIM_REQUEST_HEADER_DOMAIN = b"sharder/claim-request/header/v1"
CLAIM_REQUEST_AUTH_DOMAIN = b"sharder/claim-request/mock-auth/v1"
PROOF_REQUEST_ID_DOMAIN = b"sharder/proof-request-id/v1"


def encode_claim_request_core(**locator: Any) -> bytes:
    """Encode the exact 68-byte request core used by normalized accounting."""
    normalized = claim_request_locator_payload(**locator)
    destination = int(normalized["destination_shard"])
    header = hashlib.sha256(
        CLAIM_REQUEST_HEADER_DOMAIN + destination.to_bytes(4, "big")
    ).digest()[:16]
    core = b"".join(
        (
            header,
            int(normalized["source_shard"]).to_bytes(4, "big"),
            int(normalized["source_checkpoint_height"]).to_bytes(8, "big"),
            int(normalized["source_tx_index"]).to_bytes(4, "big"),
            int(normalized["output_index"]).to_bytes(4, "big"),
            bytes.fromhex(str(normalized["claim_key"])),
        )
    )
    if len(core) != 68:
        raise AssertionError("Canonical claim-request core is not 68 bytes.")
    return core


def _mock_claim_request_auth_bytes(**locator: Any) -> bytes:
    """Return a deterministic 64-byte stand-in bound to the exact core."""
    core = encode_claim_request_core(**locator)
    left = hashlib.sha256(CLAIM_REQUEST_AUTH_DOMAIN + b"\x00" + core).digest()
    right = hashlib.sha256(CLAIM_REQUEST_AUTH_DOMAIN + b"\x01" + core).digest()
    return left + right


def encode_signed_claim_request(**locator: Any) -> bytes:
    """Encode the retained 132-byte request used for response-ID binding."""
    signed = encode_claim_request_core(**locator) + _mock_claim_request_auth_bytes(
        **locator
    )
    if len(signed) != CLAIM_REQUEST_WIRE_BYTES:
        raise AssertionError("Canonical signed claim request is not 132 bytes.")
    return signed


def build_claim_request_id(**locator: Any) -> str:
    """Return the 16-byte request identifier encoded as 32 hex characters."""
    return hashlib.sha256(
        PROOF_REQUEST_ID_DOMAIN + encode_signed_claim_request(**locator)
    ).digest()[:16].hex()


def build_mock_claim_request_auth(
    *,
    request_id: str,
    source_shard: int,
    source_checkpoint_height: int,
    source_tx_index: int,
    output_index: int,
    claim_key: ClaimKey,
    destination_shard: int,
) -> str:
    """Return a 64-byte mock signature bound to the exact request core."""
    locator = claim_request_locator_payload(
        source_shard=source_shard,
        source_checkpoint_height=source_checkpoint_height,
        source_tx_index=source_tx_index,
        output_index=output_index,
        claim_key=claim_key,
        destination_shard=destination_shard,
    )
    if (
        not isinstance(request_id, str)
        or len(request_id) != 32
        or any(character not in "0123456789abcdef" for character in request_id)
        or request_id != build_claim_request_id(**locator)
    ):
        raise ValueError("Claim-request identifier does not bind its locator.")
    return _mock_claim_request_auth_bytes(**locator).hex()


def build_destination_receipt_commitment(
    *,
    request_id: str,
    claim_key: ClaimKey,
    destination_shard: int,
    destination_block_height: int,
    destination_block_hash: str,
) -> str:
    return commitment_hash(
        "destination-claim-receipt-emulator-v1",
        {
            "request_id": request_id,
            "claim_key": claim_key,
            "destination_shard": destination_shard,
            "destination_block_height": destination_block_height,
            "destination_block_hash": destination_block_hash,
        },
    )


def genesis_certified_checkpoint_hash(epoch: int, source_shard: int) -> str:
    return commitment_hash(
        "genesis-certified-checkpoint-v1",
        {"epoch": epoch, "source_shard": source_shard},
    )


def build_certified_checkpoint_hash(
    *,
    epoch: int,
    source_shard: int,
    source_block_height: int,
    previous_certified_checkpoint_hash: str,
    block_hash: str,
    burn_output_root: str,
) -> str:
    return commitment_hash(
        "certified-source-checkpoint-v1",
        {
            "epoch": epoch,
            "source_shard": source_shard,
            "source_block_height": source_block_height,
            "previous_certified_checkpoint_hash": previous_certified_checkpoint_hash,
            "block_hash": block_hash,
            "burn_output_root": burn_output_root,
        },
    )


def build_mock_source_certificate(
    *,
    epoch: int,
    source_shard: int,
    certified_checkpoint_hash: str,
    burn_output_root: str,
) -> dict[str, Any]:
    """Build a structural 11-of-16 mock SC; hashes are not real signatures."""
    message_digest = commitment_hash(
        "source-certificate-message-v1",
        {
            "certified_checkpoint_hash": certified_checkpoint_hash,
            "burn_output_root": burn_output_root,
        },
    )
    return mock_quorum_certificate_to_payload(
        build_mock_quorum_certificate(
            role="source-checkpoint",
            epoch=epoch,
            committee_id=build_mock_source_committee_id(epoch, source_shard),
            message_digest=message_digest,
        )
    )


def validate_mock_source_certificate(
    certificate: Any,
    *,
    epoch: int,
    source_shard: int,
    certified_checkpoint_hash: str,
    burn_output_root: str,
) -> bool:
    if not is_sha256_hex(certified_checkpoint_hash) or not is_sha256_hex(
        burn_output_root
    ):
        return False
    message_digest = commitment_hash(
        "source-certificate-message-v1",
        {
            "certified_checkpoint_hash": certified_checkpoint_hash,
            "burn_output_root": burn_output_root,
        },
    )
    return validate_mock_quorum_certificate(
        certificate,
        role="source-checkpoint",
        epoch=epoch,
        committee_id=build_mock_source_committee_id(epoch, source_shard),
        message_digest=message_digest,
    )


def encode_eoc_core(
    *,
    epoch: int,
    source_shard: int,
    cutoff_height: int,
    tip_hash: str,
) -> bytes:
    if (
        not 0 < epoch < 2**64
        or not 0 <= source_shard < 2**32
        or not 0 <= cutoff_height < 2**64
        or not is_sha256_hex(tip_hash)
    ):
        raise ValueError("End-of-epoch core fields are outside their wire ranges.")
    core = (
        b"\x45\x01"
        + epoch.to_bytes(8, "big")
        + source_shard.to_bytes(4, "big")
        + cutoff_height.to_bytes(8, "big")
        + bytes.fromhex(tip_hash)
    )
    if len(core) != 54:
        raise AssertionError("EOC core encoding must remain exactly 54 bytes.")
    return core


def build_eoc_hash(**fields: Any) -> str:
    return hashlib.sha256(encode_eoc_core(**fields)).hexdigest()


def build_mock_eoc_quorum_certificate(
    *,
    epoch: int,
    source_shard: int,
    eoc_hash: str,
) -> dict[str, Any]:
    if not is_sha256_hex(eoc_hash):
        raise ValueError("EOC hash is malformed.")
    return mock_quorum_certificate_to_payload(
        build_mock_quorum_certificate(
            role="end-of-epoch",
            epoch=epoch,
            committee_id=build_mock_source_committee_id(epoch, source_shard),
            message_digest=eoc_hash,
        )
    )


def validate_mock_eoc_quorum_certificate(
    certificate: Any,
    *,
    epoch: int,
    source_shard: int,
    eoc_hash: str,
) -> bool:
    return is_sha256_hex(eoc_hash) and validate_mock_quorum_certificate(
        certificate,
        role="end-of-epoch",
        epoch=epoch,
        committee_id=build_mock_source_committee_id(epoch, source_shard),
        message_digest=eoc_hash,
    )


def eoc_record_is_valid(
    record: Any,
    *,
    expected_epoch: int | None = None,
    expected_source_shard: int | None = None,
) -> bool:
    """Validate an EOC core and its structural deterministic mock quorum QC."""
    if not isinstance(record, dict):
        return False
    try:
        epoch = record["epoch"]
        source_shard = record["source_shard"]
        cutoff_height = record["cutoff_height"]
        tip_hash = record["tip_hash"]
        eoc_hash = record["eoc_hash"]
        eoc_qc = record["eoc_quorum_certificate"]
    except KeyError:
        return False
    if (
        type(epoch) is not int
        or type(source_shard) is not int
        or type(cutoff_height) is not int
        or not isinstance(tip_hash, str)
        or not isinstance(eoc_hash, str)
        or (expected_epoch is not None and epoch != expected_epoch)
        or (
            expected_source_shard is not None
            and source_shard != expected_source_shard
        )
    ):
        return False
    try:
        expected_hash = build_eoc_hash(
            epoch=epoch,
            source_shard=source_shard,
            cutoff_height=cutoff_height,
            tip_hash=tip_hash,
        )
    except ValueError:
        return False
    return (
        eoc_hash == expected_hash
        and validate_mock_eoc_quorum_certificate(
            eoc_qc,
            epoch=epoch,
            source_shard=source_shard,
            eoc_hash=eoc_hash,
        )
    )


def epoch_transition_seals_are_valid(
    seals: Any,
    *,
    from_epoch: int,
    expected_source_shards: set[int],
) -> bool:
    """Require one valid sealed tip/cutoff for every source in the transition."""
    if not isinstance(seals, list) or len(seals) != len(expected_source_shards):
        return False
    by_source: dict[int, dict[str, Any]] = {}
    for seal in seals:
        if not isinstance(seal, dict) or type(seal.get("source_shard")) is not int:
            return False
        source_shard = int(seal["source_shard"])
        if source_shard in by_source or source_shard not in expected_source_shards:
            return False
        if not eoc_record_is_valid(
            seal,
            expected_epoch=from_epoch,
            expected_source_shard=source_shard,
        ):
            return False
        by_source[source_shard] = seal
    return set(by_source) == expected_source_shards


def build_ordered_eoc_record_commitment(eoc_hash: str) -> str:
    if not is_sha256_hex(eoc_hash):
        raise ValueError("EOC hash is malformed.")
    return commitment_hash("lower-ordered-eoc-record-v1", {"eoc_hash": eoc_hash})


def encode_epoch_transition_payload(
    *,
    from_epoch: int,
    to_epoch: int,
    seals: list[dict[str, Any]],
) -> bytes:
    if (
        not 0 < from_epoch < 2**64
        or not 0 < to_epoch < 2**64
        or to_epoch != from_epoch + 1
        or not seals
        or len(seals) >= 2**32
    ):
        raise ValueError("Epoch transition header fields are malformed.")
    ordered = sorted(seals, key=lambda seal: int(seal["source_shard"]))
    if len({int(seal["source_shard"]) for seal in ordered}) != len(ordered):
        raise ValueError("Epoch transition repeats a source shard.")
    payload = (
        from_epoch.to_bytes(8, "big")
        + to_epoch.to_bytes(8, "big")
        + len(ordered).to_bytes(4, "big")
    )
    for seal in ordered:
        source_shard = int(seal["source_shard"])
        cutoff_height = int(seal["cutoff_height"])
        tip_hash = str(seal["tip_hash"])
        eoc_hash = str(seal["eoc_hash"])
        if (
            not 0 <= source_shard < 2**32
            or not 0 <= cutoff_height < 2**64
            or not is_sha256_hex(tip_hash)
            or not is_sha256_hex(eoc_hash)
        ):
            raise ValueError("Epoch transition seal fields are malformed.")
        payload += (
            source_shard.to_bytes(4, "big")
            + cutoff_height.to_bytes(8, "big")
            + bytes.fromhex(tip_hash)
            + bytes.fromhex(eoc_hash)
        )
    expected_length = 20 + 76 * len(ordered)
    if len(payload) != expected_length:
        raise AssertionError("Epoch transition payload size drifted from 20+76N bytes.")
    return payload


def build_epoch_transition_hash(**fields: Any) -> str:
    return hashlib.sha256(encode_epoch_transition_payload(**fields)).hexdigest()


def build_ordered_transition_record_commitment(transition_hash: str) -> str:
    if not is_sha256_hex(transition_hash):
        raise ValueError("Epoch transition hash is malformed.")
    return commitment_hash(
        "lower-ordered-transition-record-v1",
        {"transition_hash": transition_hash},
    )


def build_mock_epoch_transition_ack_auth(
    *,
    source_shard: int,
    from_epoch: int,
    to_epoch: int,
    transition_hash: str,
    eoc_hash: str,
) -> str:
    """Deterministic transition-ack authenticator; not a signature."""
    return commitment_hash(
        "epoch-transition-ack-emulator-v1",
        {
            "source_shard": source_shard,
            "from_epoch": from_epoch,
            "to_epoch": to_epoch,
            "transition_hash": transition_hash,
            "eoc_hash": eoc_hash,
        },
    )


def is_sha256_hex(value: str) -> bool:
    if len(value) != 64:
        return False
    try:
        int(value, 16)
    except ValueError:
        return False
    return True


@dataclass(frozen=True)
class BurnOutput:
    """Immutable source output whose complete semantics are proof-bound."""

    source_shard: int
    dest_shard: int
    tx_id: int
    output_index: int
    receiver: str
    amount: int

    @property
    def claim_key(self) -> ClaimKey:
        integer_fields = (
            (self.source_shard, 4, "source_shard"),
            (self.tx_id, 32, "tx_id"),
            (self.output_index, 4, "output_index"),
        )
        encoded: list[bytes] = []
        for value, width, label in integer_fields:
            if (
                type(value) is not int
                or value < 0
                or value >= 1 << (8 * width)
            ):
                raise ValueError(f"Claim-key {label} is outside its wire field.")
            encoded.append(value.to_bytes(width, "big"))
        if self.output_index >= SOURCE_OUTPUTS_PER_TRANSACTION:
            raise ValueError("Claim-key output index exceeds J_max=16.")
        return hashlib.sha256(
            b"sharder/claim-key/v1" + b"".join(encoded)
        ).hexdigest()

    def binding_payload(self) -> dict[str, Any]:
        return {
            "source_shard": self.source_shard,
            "dest_shard": self.dest_shard,
            "tx_id": self.tx_id,
            "output_index": self.output_index,
            "receiver": self.receiver,
            "amount": self.amount,
        }

    def commitment(self) -> str:
        return commitment_hash("burn-output-v1", self.binding_payload())


EMULATOR_EPOCH = 1
WORKLOAD_SENDERS_PER_SHARD = 64
SOURCE_OUTPUT_TREE_DEPTH = 20
SOURCE_OUTPUTS_PER_TRANSACTION = 16
SOURCE_TX_INDEX_LIMIT = 1 << 16
SOURCE_OUTPUT_TREE_CAPACITY = 1 << SOURCE_OUTPUT_TREE_DEPTH
SOURCE_BURN_EMPTY_LEAF_DOMAIN = b"sharder/source-burn/empty-leaf/v1"
SOURCE_BURN_OUTPUT_LEAF_DOMAIN = b"sharder/source-burn/output-leaf/v1"
SOURCE_BURN_INTERNAL_NODE_DOMAIN = b"sharder/source-burn/internal-node/v1"
EMULATOR_RECEIVER_WIRE_DOMAIN = b"sharder/receiver-id/v1"


def _source_burn_domain_hash(domain: bytes, *parts: bytes) -> str:
    """Return the normalized wire-domain SHA-256 digest as lowercase hex."""
    digest = hashlib.sha256()
    digest.update(domain)
    for part in parts:
        digest.update(part)
    return digest.hexdigest()


def receiver_wire_bytes(receiver: str) -> bytes:
    """Map the emulator receiver label to the normalized raw 32-byte field.

    Human-readable labels retained by the emulator are deterministically
    mapped to 32 bytes; that adapter is outside the canonical 84-byte output
    encoding itself and never pads or truncates an identifier.
    """
    if not isinstance(receiver, str) or not receiver:
        raise ValueError("Receiver must be a non-empty string identifier.")
    return hashlib.sha256(
        EMULATOR_RECEIVER_WIRE_DOMAIN + receiver.encode("utf-8")
    ).digest()


def encode_burn_output_wire(output: BurnOutput) -> bytes:
    """Encode the exact normalized 84-byte burn-output leaf payload."""
    if not isinstance(output, BurnOutput):
        raise ValueError("Burn output is malformed.")
    integer_bounds = (
        (output.source_shard, 4, "source_shard"),
        (output.dest_shard, 4, "dest_shard"),
        (output.tx_id, 32, "tx_id"),
        (output.output_index, 4, "output_index"),
        (output.amount, 8, "amount"),
    )
    encoded: list[bytes] = []
    for value, width, label in integer_bounds:
        if (
            type(value) is not int
            or value < 0
            or value >= 1 << (8 * width)
        ):
            raise ValueError(f"Burn-output {label} is outside its wire field.")
        encoded.append(value.to_bytes(width, "big"))
    if output.output_index >= SOURCE_OUTPUTS_PER_TRANSACTION:
        raise ValueError("Burn-output index exceeds J_max=16.")
    return b"".join(
        (
            encoded[0],
            encoded[1],
            encoded[2],
            encoded[3],
            receiver_wire_bytes(output.receiver),
            encoded[4],
        )
    )


def burn_output_leaf_commitment(output: BurnOutput) -> str:
    """Hash only the canonical 84-byte output; its sparse slot binds `(t,j)`."""
    payload = encode_burn_output_wire(output)
    return source_burn_output_leaf_hash(payload)


def source_burn_output_leaf_hash(output_payload: bytes) -> str:
    """Hash an externally supplied exact 84-byte normalized output payload."""
    if not isinstance(output_payload, bytes) or len(output_payload) != 84:
        raise ValueError("Source burn-output leaf requires exactly 84 bytes.")
    return _source_burn_domain_hash(SOURCE_BURN_OUTPUT_LEAF_DOMAIN, output_payload)


SOURCE_OUTPUT_EMPTY_LEAF = _source_burn_domain_hash(
    SOURCE_BURN_EMPTY_LEAF_DOMAIN
)


def source_output_internal_node_hash(left: str, right: str) -> str:
    """Hash an ordered pair of 32-byte source-tree children."""
    if not is_sha256_hex(left) or not is_sha256_hex(right):
        raise ValueError("Source-tree children must be 32-byte hashes.")
    return _source_burn_domain_hash(
        SOURCE_BURN_INTERNAL_NODE_DOMAIN,
        bytes.fromhex(left),
        bytes.fromhex(right),
    )


def _build_source_output_empty_subtree_hashes() -> tuple[str, ...]:
    hashes = [SOURCE_OUTPUT_EMPTY_LEAF]
    for _ in range(SOURCE_OUTPUT_TREE_DEPTH):
        hashes.append(source_output_internal_node_hash(hashes[-1], hashes[-1]))
    return tuple(hashes)


SOURCE_OUTPUT_EMPTY_SUBTREE_HASHES = _build_source_output_empty_subtree_hashes()
EMPTY_BURN_OUTPUT_ROOT = SOURCE_OUTPUT_EMPTY_SUBTREE_HASHES[-1]
LOWER_SOURCE_RECORD_CAPACITY = 1024
LOWER_SOURCE_RECORD_TREE_DEPTH = 10
LOWER_EMPTY_SOURCE_RECORD_LEAF = commitment_hash(
    "lower-source-record-empty-v1",
    {},
)
SOURCE_CHECKPOINT_RECORD_WIRE_BYTES = 822
LOWER_HEADER_WIRE_BYTES = 344
LOWER_FINALITY_CERTIFICATE_WIRE_BYTES = 706
CLAIM_REQUEST_WIRE_BYTES = 132
CLAIM_PROOF_RESPONSE_WIRE_BYTES = 3048
EOC_CORE_WIRE_BYTES = 54
EOC_CERTIFIED_WIRE_BYTES = 760
METRICS_SCHEMA_VERSION = "2026-08-22.12"
OUTPUT_TENTATIVE = "TENTATIVE"
OUTPUT_SOURCE_CERTIFIED = "SOURCE_CERTIFIED"
OUTPUT_LOWER_FINALIZED = "LOWER_FINALIZED"
OUTPUT_CLAIMED = "CLAIMED"
CONTROL_PRIORITY_BURST_LIMIT = 64
PROOF_RECEIPT_BATCH_LIMIT = 64
DURABLE_CONTROL_BATCH_WINDOW_SIM_SEC = 2.5

# Client workload and its local claim-intent companion use the regular lane.
# Every inter-node protocol transition uses the control lane.  FIFO order is
# retained within each lane, and a waiting regular item is forced after at most
# CONTROL_PRIORITY_BURST_LIMIT control deliveries.
REGULAR_INBOX_MESSAGE_KINDS = frozenset({"client_tx", "claim_intent", "candidate"})
INBOX_MESSAGE_KINDS = (
    "client_tx",
    "claim_intent",
    "claim_request",
    "proof_response",
    "proof_receipt",
    "ordered_burn_block",
    "block_publication_ack",
    "shard_block_publication",
    "candidate",
    "digest",
    "eoc_publication",
    "epoch_transition",
    "epoch_transition_ack",
    "2pc_prepare",
    "2pc_vote",
    "2pc_commit",
    "2pc_ack",
    "shutdown",
    "other",
)
SCHEDULED_ACTION_KINDS = (
    "claim_retry",
    "proof_response_delivery",
    "proof_verification",
    "durable_outbox_retry",
    "2pc_message",
    "other",
)


class BoundedPriorityInbox:
    """Two-lane queue with deterministic bounded control priority.

    Anchored lower/shard block deadlines remain outside this queue and are
    checked before every dequeue.  This class only chooses the next message
    after those deadlines have been serviced.
    """

    def __init__(self, control_burst_limit: int = CONTROL_PRIORITY_BURST_LIMIT):
        if type(control_burst_limit) is not int or control_burst_limit <= 0:
            raise ValueError("Control-priority burst limit must be positive.")
        self.control_burst_limit = control_burst_limit
        self._control: deque[dict[str, Any]] = deque()
        self._regular: deque[dict[str, Any]] = deque()
        self._condition = threading.Condition()
        self._control_streak = 0
        self._unfinished_tasks = 0

    @staticmethod
    def _is_control(item: dict[str, Any]) -> bool:
        return str(item.get("kind", "other")) not in REGULAR_INBOX_MESSAGE_KINDS

    def put(self, item: dict[str, Any]) -> None:
        if not isinstance(item, dict):
            raise TypeError("Protocol inbox items must be dictionaries.")
        with self._condition:
            target = self._control if self._is_control(item) else self._regular
            target.append(item)
            self._unfinished_tasks += 1
            self._condition.notify()

    def _pop_ready(self) -> dict[str, Any]:
        if self._control and (
            not self._regular or self._control_streak < self.control_burst_limit
        ):
            self._control_streak += 1
            return self._control.popleft()
        if self._regular:
            self._control_streak = 0
            return self._regular.popleft()
        if self._control:
            self._control_streak += 1
            return self._control.popleft()
        raise queue.Empty

    def get(self, block: bool = True, timeout: float | None = None) -> dict[str, Any]:
        if timeout is not None and timeout < 0.0:
            raise ValueError("Queue timeout must be nonnegative.")
        with self._condition:
            if not block:
                return self._pop_ready()
            deadline = None if timeout is None else time.monotonic() + timeout
            while not self._control and not self._regular:
                if deadline is None:
                    self._condition.wait()
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    raise queue.Empty
                self._condition.wait(remaining)
            return self._pop_ready()

    def get_nowait(self) -> dict[str, Any]:
        return self.get(block=False)

    def drain_consecutive_kind(
        self,
        kind: str,
        limit: int,
    ) -> list[dict[str, Any]]:
        """Pop an immediately available same-kind prefix without breaking fairness."""
        if limit <= 0:
            return []
        with self._condition:
            target = (
                self._regular
                if kind in REGULAR_INBOX_MESSAGE_KINDS
                else self._control
            )
            if target is self._control and self._regular:
                limit = min(
                    limit,
                    max(0, self.control_burst_limit - self._control_streak),
                )
            drained: list[dict[str, Any]] = []
            while (
                len(drained) < limit
                and target
                and str(target[0].get("kind", "other")) == kind
            ):
                drained.append(target.popleft())
                if target is self._control:
                    self._control_streak += 1
                else:
                    self._control_streak = 0
            return drained

    def requeue_front(self, items: list[dict[str, Any]]) -> None:
        """Restore an already-dequeued batch in its original lane order."""
        with self._condition:
            for item in reversed(items):
                target = self._control if self._is_control(item) else self._regular
                target.appendleft(item)
            if items:
                self._condition.notify_all()

    def qsize(self) -> int:
        with self._condition:
            return len(self._control) + len(self._regular)

    def empty(self) -> bool:
        return self.qsize() == 0

    def kind_counts(self) -> dict[str, int]:
        with self._condition:
            counts = {kind: 0 for kind in INBOX_MESSAGE_KINDS}
            for item in (*self._control, *self._regular):
                kind = str(item.get("kind", "other"))
                counts[kind if kind in counts else "other"] += 1
            return counts

    def task_done(self) -> None:
        with self._condition:
            if self._unfinished_tasks <= 0:
                raise ValueError("task_done() called too many times")
            self._unfinished_tasks -= 1


def artifact_protocol_contract() -> dict[str, Any]:
    """Machine-checkable protocol semantics copied into every metadata artifact."""
    return {
        "schema_version": METRICS_SCHEMA_VERSION,
        "source_checkpoint": {
            "canonical_id": "H(domain || encode(r))",
            "core_fields": [
                "epoch",
                "source_shard",
                "height",
                "previous_certified_checkpoint_hash",
                "block_hash",
                "burn_output_root",
            ],
            "proof_root_field": "burn_output_root",
            "protocol_state_root_field_present": False,
            "authentication": "structural_11_of_16_deterministic_mock_certificate",
        },
        "source_burn_output_tree": {
            "layout": "fixed_depth_20_sparse",
            "capacity": SOURCE_OUTPUT_TREE_CAPACITY,
            "source_tx_index_bound": "0 <= t < 2^16",
            "outputs_per_transaction": SOURCE_OUTPUTS_PER_TRANSACTION,
            "slot_rule": "16*t+j",
            "occupied_leaf_payload": "exact_84_byte_output_only",
            "empty_subtrees_precomputed": True,
            "hash_domains": {
                "empty_leaf": SOURCE_BURN_EMPTY_LEAF_DOMAIN.decode("ascii"),
                "output_leaf": SOURCE_BURN_OUTPUT_LEAF_DOMAIN.decode("ascii"),
                "internal_node": SOURCE_BURN_INTERNAL_NODE_DOMAIN.decode("ascii"),
            },
            "witness_sibling_hashes": SOURCE_OUTPUT_TREE_DEPTH,
            "directions_derived_from_authenticated_locator": True,
            "wire_leaf_index_count_or_direction_fields_present": False,
            "execution_boundaries": {
                "source_proposer": (
                    "hash_each_exact_output_leaf_then_each_unique_occupied_parent"
                ),
                "lower_validator": "reconstruct_root_and_verify_each_retained_path",
                "destination_validator": "hash_output_leaf_plus_20_internal_nodes",
                "empty_tree_allocation": "none_precomputed_empty_subtree_hashes",
                "separate_hash_operation_counter_in_prototype_csv": False,
                "normalized_resource_authority": (
                    "canonical_sorted_updates_charge_21_hashes_per_occupied_output"
                ),
            },
        },
        "lower_membership": {
            "typed_source_leaf_payload": ["canonical_scid"],
            "capacity": LOWER_SOURCE_RECORD_CAPACITY,
            "tree_depth": LOWER_SOURCE_RECORD_TREE_DEPTH,
            "domain_separated_from_burn_output_tree": True,
            "header_fields_include": [
                "ordered_records_root",
                "record_count",
                "start_global_version",
            ],
            "ordered_version_rule": "start_global_version + record_index",
            "finality_certificate_binds_entire_header": True,
        },
        "mock_certificate_structure": {
            "committee_size": MOCK_COMMITTEE_SIZE,
            "f_byzantine": MOCK_COMMITTEE_F,
            "quorum": MOCK_COMMITTEE_QUORUM,
            "signer_bitmap_bytes": MOCK_SIGNER_BITMAP_BYTES,
            "roles": ["source-checkpoint", "lower-finality", "end-of-epoch"],
            "ordered_distinct_in_committee_signer_list_required": True,
            "per_seat_hash_authenticator_not_real_signature": True,
        },
        "source_output_lifecycle": [
            OUTPUT_TENTATIVE,
            OUTPUT_SOURCE_CERTIFIED,
            OUTPUT_LOWER_FINALIZED,
            OUTPUT_CLAIMED,
        ],
        "source_publication_retention": "until_valid_lower_fc_membership",
        "claim_transport": "pull_only",
        "proof_push_outbox_present": False,
        "early_authenticated_request_policy": (
            "durably_retained_and_deduplicated_until_lower_finality_then_answered"
        ),
        "destination_retry_policy": "one_live_timer_per_unresolved_claim",
        "proof_receipt_batch_limit": PROOF_RECEIPT_BATCH_LIMIT,
        "proof_receipt_batch_commit": "validate_all_then_one_atomic_replace",
        "durable_pull_control_batching": {
            "window_sim_sec": DURABLE_CONTROL_BATCH_WINDOW_SIM_SEC,
            "flush_at_item_cap": PROOF_RECEIPT_BATCH_LIMIT,
            "volatile_precommit_items_counted_as_pending_inbox": True,
            "crash_recovery": "destination_retry_or_idempotent_duplicate_response",
        },
        "shard_scheduler": {
            "anchored_block_deadlines_first": True,
            "control_priority_burst_limit": CONTROL_PRIORITY_BURST_LIMIT,
            "regular_lane_forced_after_control_burst": True,
        },
        "claim_request": {
            "signed_core_bytes": 68,
            "mock_authenticator_bytes": 64,
            "signed_request_bytes": CLAIM_REQUEST_WIRE_BYTES,
            "response_request_id_bytes": 16,
            "locator_fields": [
                "source_shard",
                "source_checkpoint_height",
                "source_tx_index",
                "output_index",
                "claim_key",
                "destination_header_context",
            ],
        },
        "proof_material": {
            "durable_reusable": (
                "output_plus_fixed_source_path_plus_source_SC_plus_lower_header_FC_path"
            ),
            "request_specific": "request_id_plus_64_byte_mock_response_authenticator",
            "request_specific_fields_persisted_with_reusable_material": False,
        },
        "receipt_gc_enabled": False,
        "epoch_handoff": {
            "phases": ["ACTIVE", "FREEZING", "SEALED"],
            "seal_record": "separate_EOC",
            "transition_retransmitted_until_all_shard_acks": True,
        },
        "durability": {
            "shard_state": "atomic_replace_unified_per_shard_document",
            "shard_state_schema": "atomic-shard-state-v8",
            "lower_state": "atomic_replace_lower_chain_document",
            "lower_state_schema": "lower-chain-state-v3",
            "live_source_periodically_replays_durable_publications": True,
            "source_restart_replays_durable_publications": True,
            "transport_acceptance_clears_source_publication": False,
            "lower_restart_replays_finalized_source_records": True,
            "lower_restart_replays_unacked_transition": True,
            "claim_request_waiters_share_atomic_shard_document": True,
            "waiter_removed_only_after_valid_destination_receipt": True,
        },
        "wire_bytes": {
            "source_checkpoint_record": SOURCE_CHECKPOINT_RECORD_WIRE_BYTES,
            "lower_header": LOWER_HEADER_WIRE_BYTES,
            "lower_finality_certificate": LOWER_FINALITY_CERTIFICATE_WIRE_BYTES,
            "claim_request": CLAIM_REQUEST_WIRE_BYTES,
            "claim_proof_response": CLAIM_PROOF_RESPONSE_WIRE_BYTES,
            "eoc_core": EOC_CORE_WIRE_BYTES,
            "certified_eoc": EOC_CERTIFIED_WIRE_BYTES,
        },
        "persistent_storage_fields": [
            "lower_persistent_storage_bytes",
            "shard_persistent_storage_bytes",
            "source_persistent_storage_bytes",
            "destination_persistent_storage_bytes",
            "persistent_storage_bytes",
        ],
    }


def source_output_leaf_slot(source_tx_index: int, output_index: int) -> int:
    """Derive the depth-20 leaf position from the signed request locator.

    The evaluated schema admits at most 2^16 transaction positions per source
    checkpoint and 16 output positions per transaction.  Both indices remain
    4-byte wire fields; values outside this concrete tree profile are rejected.
    """
    if (
        type(source_tx_index) is not int
        or type(output_index) is not int
        or not 0 <= source_tx_index < SOURCE_TX_INDEX_LIMIT
        or not 0 <= output_index < SOURCE_OUTPUTS_PER_TRANSACTION
    ):
        raise ValueError("Source-output locator is outside the depth-20 profile.")
    return SOURCE_OUTPUTS_PER_TRANSACTION * source_tx_index + output_index


def build_sparse_source_output_tree(
    positioned_leaves: dict[int, str],
) -> tuple[str, tuple[dict[int, str], ...]]:
    """Build only occupied branches of the fixed depth-20 source-output tree."""
    if not isinstance(positioned_leaves, dict):
        raise ValueError("Sparse source-output leaves must be a position map.")
    level: dict[int, str] = {}
    for position, leaf in positioned_leaves.items():
        if (
            type(position) is not int
            or not 0 <= position < SOURCE_OUTPUT_TREE_CAPACITY
            or not isinstance(leaf, str)
            or not is_sha256_hex(leaf)
            or position in level
        ):
            raise ValueError("Sparse source-output leaf is malformed or duplicated.")
        level[position] = leaf

    levels: list[dict[int, str]] = [level]
    for depth in range(SOURCE_OUTPUT_TREE_DEPTH):
        empty_child = SOURCE_OUTPUT_EMPTY_SUBTREE_HASHES[depth]
        parent_positions = {position // 2 for position in level}
        level = {
            parent: source_output_internal_node_hash(
                levels[-1].get(2 * parent, empty_child),
                levels[-1].get(2 * parent + 1, empty_child),
            )
            for parent in parent_positions
        }
        levels.append(level)
    root = levels[-1].get(0, EMPTY_BURN_OUTPUT_ROOT)
    return root, tuple(levels)


def build_sparse_source_output_witness(
    levels: tuple[dict[int, str], ...],
    leaf_position: int,
) -> HashWitness:
    if (
        len(levels) != SOURCE_OUTPUT_TREE_DEPTH + 1
        or type(leaf_position) is not int
        or not 0 <= leaf_position < SOURCE_OUTPUT_TREE_CAPACITY
        or leaf_position not in levels[0]
    ):
        raise ValueError("Sparse source-output witness input is malformed.")
    witness: list[str] = []
    position = leaf_position
    for depth in range(SOURCE_OUTPUT_TREE_DEPTH):
        sibling = levels[depth].get(
            position ^ 1,
            SOURCE_OUTPUT_EMPTY_SUBTREE_HASHES[depth],
        )
        if not is_sha256_hex(sibling):
            raise ValueError("Sparse source-output sibling is malformed.")
        witness.append(sibling)
        position //= 2
    return tuple(witness)


def verify_sparse_source_output_witness(
    *,
    leaf: str,
    leaf_position: int,
    witness: HashWitness,
    expected_root: str,
) -> bool:
    if (
        not is_sha256_hex(leaf)
        or type(leaf_position) is not int
        or not 0 <= leaf_position < SOURCE_OUTPUT_TREE_CAPACITY
        or not isinstance(witness, tuple)
        or len(witness) != SOURCE_OUTPUT_TREE_DEPTH
        or any(not isinstance(sibling, str) or not is_sha256_hex(sibling) for sibling in witness)
        or not is_sha256_hex(expected_root)
    ):
        return False
    current = leaf
    position = leaf_position
    for sibling in witness:
        current = (
            source_output_internal_node_hash(sibling, current)
            if position & 1
            else source_output_internal_node_hash(current, sibling)
        )
        position //= 2
    return current == expected_root


def hash_witness_from_payload(payload: Any, *, expected_depth: int) -> HashWitness:
    """Decode a fixed-depth path whose directions are derived from its index."""
    if (
        not isinstance(payload, (list, tuple))
        or len(payload) != expected_depth
        or any(not isinstance(item, str) or not is_sha256_hex(item) for item in payload)
    ):
        raise ValueError("Fixed-depth hash witness payload is malformed.")
    return tuple(payload)


def build_ordered_source_record_commitment(
    *,
    scid: str,
) -> str:
    if not is_sha256_hex(scid):
        raise ValueError("Canonical source-checkpoint identifier is malformed.")
    return commitment_hash(
        "lower-ordered-source-record-v1",
        {"scid": scid},
    )


def lower_ordered_record_parent(left: str, right: str) -> str:
    return commitment_hash("lower-ordered-record-node-v1", [left, right])


LowerOrderedRecordTreeLevels = tuple[tuple[str, ...], ...]


def build_lower_ordered_records_tree_with_levels(
    ordered_record_leaves: list[str],
) -> tuple[str, list[str], LowerOrderedRecordTreeLevels]:
    if (
        not ordered_record_leaves
        or len(ordered_record_leaves) > LOWER_SOURCE_RECORD_CAPACITY
        or any(not is_sha256_hex(leaf) for leaf in ordered_record_leaves)
    ):
        raise ValueError("Lower ordered-record batch is outside the fixed tree capacity.")
    padded = list(ordered_record_leaves)
    padded.extend(
        [LOWER_EMPTY_SOURCE_RECORD_LEAF]
        * (LOWER_SOURCE_RECORD_CAPACITY - len(padded))
    )
    levels: list[tuple[str, ...]] = [tuple(padded)]
    while len(levels[-1]) > 1:
        previous = levels[-1]
        levels.append(
            tuple(
                lower_ordered_record_parent(
                    previous[index],
                    previous[index + 1],
                )
                for index in range(0, len(previous), 2)
            )
        )
    frozen_levels = tuple(levels)
    return frozen_levels[-1][0], padded, frozen_levels


def build_lower_ordered_records_tree(
    ordered_record_leaves: list[str],
) -> tuple[str, list[str]]:
    root, padded, _levels = build_lower_ordered_records_tree_with_levels(
        ordered_record_leaves
    )
    return root, padded


def build_lower_ordered_record_witness_from_levels(
    levels: LowerOrderedRecordTreeLevels,
    record_index: int,
) -> HashWitness:
    if (
        len(levels) != LOWER_SOURCE_RECORD_TREE_DEPTH + 1
        or type(record_index) is not int
        or not 0 <= record_index < LOWER_SOURCE_RECORD_CAPACITY
        or any(
            len(level) != LOWER_SOURCE_RECORD_CAPACITY >> depth
            for depth, level in enumerate(levels)
        )
    ):
        raise ValueError("Lower ordered-record tree levels are malformed.")
    index = record_index
    witness: list[str] = []
    for level in levels[:-1]:
        sibling_index = index - 1 if index % 2 else index + 1
        sibling = level[sibling_index]
        if not is_sha256_hex(sibling):
            raise ValueError("Lower ordered-record sibling is malformed.")
        witness.append(sibling)
        index //= 2
    return tuple(witness)


def build_lower_ordered_record_witness(
    padded_leaves: list[str],
    record_index: int,
) -> HashWitness:
    if (
        len(padded_leaves) != LOWER_SOURCE_RECORD_CAPACITY
        or not 0 <= record_index < LOWER_SOURCE_RECORD_CAPACITY
        or any(not is_sha256_hex(leaf) for leaf in padded_leaves)
    ):
        raise ValueError("Lower ordered-record witness input is malformed.")
    levels: list[tuple[str, ...]] = [tuple(padded_leaves)]
    while len(levels[-1]) > 1:
        previous = levels[-1]
        levels.append(
            tuple(
                lower_ordered_record_parent(
                    previous[position],
                    previous[position + 1],
                )
                for position in range(0, len(previous), 2)
            )
        )
    return build_lower_ordered_record_witness_from_levels(
        tuple(levels),
        record_index,
    )


def verify_lower_ordered_record_witness(
    *,
    leaf: str,
    record_index: int,
    witness: HashWitness,
    expected_root: str,
) -> bool:
    if (
        not is_sha256_hex(leaf)
        or not is_sha256_hex(expected_root)
        or not 0 <= record_index < LOWER_SOURCE_RECORD_CAPACITY
        or len(witness) != LOWER_SOURCE_RECORD_TREE_DEPTH
    ):
        return False
    current = leaf
    index = record_index
    for sibling in witness:
        if not is_sha256_hex(sibling):
            return False
        current = (
            lower_ordered_record_parent(sibling, current)
            if index % 2 == 1
            else lower_ordered_record_parent(current, sibling)
        )
        index //= 2
    return current == expected_root


def genesis_lower_header_hash(epoch: int) -> str:
    return commitment_hash("genesis-lower-header-v1", {"epoch": epoch})


def build_lower_header_hash(
    *,
    epoch: int,
    lower_round_index: int,
    previous_lower_header_hash: str,
    ordered_records_root: str,
    record_count: int,
    start_global_version: int,
    lower_proposer: str,
) -> str:
    return commitment_hash(
        "lower-block-header-v1",
        {
            "epoch": epoch,
            "lower_round_index": lower_round_index,
            "previous_lower_header_hash": previous_lower_header_hash,
            "ordered_records_root": ordered_records_root,
            "record_count": record_count,
            "start_global_version": start_global_version,
            "lower_proposer": lower_proposer,
        },
    )


def build_finality_certificate(
    *,
    epoch: int,
    lower_round_index: int,
    previous_lower_header_hash: str,
    lower_header_hash: str,
    ordered_records_root: str,
    record_count: int,
    start_global_version: int,
    lower_proposer: str,
) -> dict[str, Any]:
    """Build a structural 11-of-16 mock lower FC over the complete header."""
    expected_header = build_lower_header_hash(
        epoch=epoch,
        lower_round_index=lower_round_index,
        previous_lower_header_hash=previous_lower_header_hash,
        ordered_records_root=ordered_records_root,
        record_count=record_count,
        start_global_version=start_global_version,
        lower_proposer=lower_proposer,
    )
    if lower_header_hash != expected_header:
        raise ValueError("Lower finality certificate input does not match its header.")
    return mock_quorum_certificate_to_payload(
        build_mock_quorum_certificate(
            role="lower-finality",
            epoch=epoch,
            committee_id=build_mock_lower_committee_id(epoch),
            message_digest=lower_header_hash,
        )
    )


def validate_finality_certificate(
    certificate: Any,
    *,
    epoch: int,
    lower_round_index: int,
    previous_lower_header_hash: str,
    lower_header_hash: str,
    ordered_records_root: str,
    record_count: int,
    start_global_version: int,
    lower_proposer: str,
) -> bool:
    expected_header = build_lower_header_hash(
        epoch=epoch,
        lower_round_index=lower_round_index,
        previous_lower_header_hash=previous_lower_header_hash,
        ordered_records_root=ordered_records_root,
        record_count=record_count,
        start_global_version=start_global_version,
        lower_proposer=lower_proposer,
    )
    return (
        lower_header_hash == expected_header
        and validate_mock_quorum_certificate(
            certificate,
            role="lower-finality",
            epoch=epoch,
            committee_id=build_mock_lower_committee_id(epoch),
            message_digest=lower_header_hash,
        )
    )


@dataclass(frozen=True)
class ClaimProof:
    """Immutable destination proof; every claim-semantic field is hash-bound."""

    epoch: int
    source_shard: int
    dest_shard: int
    tx_id: int
    output_index: int
    receiver: str
    amount: int
    source_block_height: int
    previous_certified_checkpoint_hash: str
    block_hash: str
    burn_output_root: str
    source_certificate: MockQuorumCertificate
    merkle_witness: HashWitness
    ordered_version: int
    lower_round_index: int
    previous_lower_header_hash: str
    lower_header_hash: str
    lower_ordered_records_root: str
    lower_record_count: int
    lower_record_index: int
    lower_record_witness: HashWitness
    lower_start_global_version: int
    lower_proposer: str
    finality_certificate: MockQuorumCertificate

    @property
    def output(self) -> BurnOutput:
        return BurnOutput(
            source_shard=self.source_shard,
            dest_shard=self.dest_shard,
            tx_id=self.tx_id,
            output_index=self.output_index,
            receiver=self.receiver,
            amount=self.amount,
        )

    @property
    def claim_key(self) -> ClaimKey:
        return self.output.claim_key

    def binding_payload(self) -> dict[str, Any]:
        return {
            **self.output.binding_payload(),
            "epoch": self.epoch,
            "source_block_height": self.source_block_height,
            "previous_certified_checkpoint_hash": self.previous_certified_checkpoint_hash,
            "block_hash": self.block_hash,
            "burn_output_root": self.burn_output_root,
            "source_certificate": self.source_certificate.binding_payload(),
            "merkle_witness": list(self.merkle_witness),
            "ordered_version": self.ordered_version,
            "lower_round_index": self.lower_round_index,
            "previous_lower_header_hash": self.previous_lower_header_hash,
            "lower_header_hash": self.lower_header_hash,
            "lower_ordered_records_root": self.lower_ordered_records_root,
            "lower_record_count": self.lower_record_count,
            "lower_record_index": self.lower_record_index,
            "lower_record_witness": list(self.lower_record_witness),
            "lower_start_global_version": self.lower_start_global_version,
            "lower_proposer": self.lower_proposer,
            "finality_certificate": self.finality_certificate.binding_payload(),
        }


def build_proof_material_commitment(proof: ClaimProof) -> str:
    """Local durable-material checksum; it is not a wire field or signature."""
    if not isinstance(proof, ClaimProof):
        raise ValueError("Claim proof material is malformed.")
    return commitment_hash("claim-proof-material-v2", proof.binding_payload())


def build_mock_proof_response_auth(*, request_id: str, proof: ClaimProof) -> str:
    """Request-specific mock stand-in for the response's 64-byte signature."""
    if (
        not isinstance(request_id, str)
        or len(request_id) != 32
        or any(character not in "0123456789abcdef" for character in request_id)
        or not isinstance(proof, ClaimProof)
    ):
        raise ValueError("Proof-response authentication context is malformed.")
    context = (
        bytes.fromhex(request_id)
        + canonical_json(proof.binding_payload()).encode("ascii")
    )
    domain = b"sharder/claim-proof-response/mock-auth/v1"
    return (
        hashlib.sha256(domain + b"\x00" + context).digest()
        + hashlib.sha256(domain + b"\x01" + context).digest()
    ).hex()


def validate_claim_proof(
    proof: ClaimProof,
    destination_shard: int,
    *,
    source_tx_index: int,
) -> bool:
    if not isinstance(proof, ClaimProof):
        return False
    integer_fields = (
        proof.epoch,
        proof.source_shard,
        proof.dest_shard,
        proof.tx_id,
        proof.output_index,
        proof.amount,
        proof.source_block_height,
        proof.ordered_version,
        proof.lower_round_index,
        proof.lower_record_count,
        proof.lower_record_index,
        proof.lower_start_global_version,
    )
    string_fields = (
        proof.receiver,
        proof.previous_certified_checkpoint_hash,
        proof.block_hash,
        proof.burn_output_root,
        proof.previous_lower_header_hash,
        proof.lower_header_hash,
        proof.lower_ordered_records_root,
        proof.lower_proposer,
    )
    if any(type(value) is not int for value in integer_fields):
        return False
    if any(not isinstance(value, str) for value in string_fields):
        return False
    if (
        not isinstance(proof.source_certificate, MockQuorumCertificate)
        or not isinstance(proof.finality_certificate, MockQuorumCertificate)
    ):
        return False
    if (
        type(source_tx_index) is not int
        or not isinstance(proof.merkle_witness, tuple)
        or len(proof.merkle_witness) != SOURCE_OUTPUT_TREE_DEPTH
        or any(not isinstance(sibling, str) for sibling in proof.merkle_witness)
    ):
        return False
    if (
        not isinstance(proof.lower_record_witness, tuple)
        or len(proof.lower_record_witness) != LOWER_SOURCE_RECORD_TREE_DEPTH
        or any(not isinstance(sibling, str) for sibling in proof.lower_record_witness)
    ):
        return False
    if (
        proof.source_shard < 0
        or proof.source_shard >= 2**32
        or proof.epoch <= 0
        or proof.dest_shard != destination_shard
        or proof.dest_shard < 0
        or proof.dest_shard >= 2**32
        or proof.source_shard == proof.dest_shard
        or proof.tx_id < 0
        or proof.tx_id >= 2**256
        or proof.output_index < 0
        or proof.output_index >= SOURCE_OUTPUTS_PER_TRANSACTION
        or proof.amount <= 0
        or proof.amount >= 2**64
        or not proof.receiver
        or proof.source_block_height <= 0
        or proof.ordered_version <= 0
        or proof.lower_round_index <= 0
        or proof.lower_record_count <= 0
        or proof.lower_record_count > LOWER_SOURCE_RECORD_CAPACITY
        or proof.lower_record_index < 0
        or proof.lower_record_index >= proof.lower_record_count
        or proof.lower_start_global_version <= 0
        or proof.ordered_version
        != proof.lower_start_global_version + proof.lower_record_index
        or not proof.lower_proposer
    ):
        return False
    if not all(
        is_sha256_hex(value)
        for value in (
            proof.block_hash,
            proof.previous_certified_checkpoint_hash,
            proof.burn_output_root,
            proof.previous_lower_header_hash,
            proof.lower_header_hash,
            proof.lower_ordered_records_root,
        )
    ):
        return False

    canonical_scid = build_certified_checkpoint_hash(
        epoch=proof.epoch,
        source_shard=proof.source_shard,
        source_block_height=proof.source_block_height,
        previous_certified_checkpoint_hash=proof.previous_certified_checkpoint_hash,
        block_hash=proof.block_hash,
        burn_output_root=proof.burn_output_root,
    )
    if not validate_mock_source_certificate(
        proof.source_certificate,
        epoch=proof.epoch,
        source_shard=proof.source_shard,
        certified_checkpoint_hash=canonical_scid,
        burn_output_root=proof.burn_output_root,
    ):
        return False
    source_record_leaf = build_ordered_source_record_commitment(scid=canonical_scid)
    if not verify_lower_ordered_record_witness(
        leaf=source_record_leaf,
        record_index=proof.lower_record_index,
        witness=proof.lower_record_witness,
        expected_root=proof.lower_ordered_records_root,
    ):
        return False
    expected_lower_header = build_lower_header_hash(
        epoch=proof.epoch,
        lower_round_index=proof.lower_round_index,
        previous_lower_header_hash=proof.previous_lower_header_hash,
        ordered_records_root=proof.lower_ordered_records_root,
        record_count=proof.lower_record_count,
        start_global_version=proof.lower_start_global_version,
        lower_proposer=proof.lower_proposer,
    )
    if proof.lower_header_hash != expected_lower_header:
        return False
    if not validate_finality_certificate(
        proof.finality_certificate,
        epoch=proof.epoch,
        lower_round_index=proof.lower_round_index,
        previous_lower_header_hash=proof.previous_lower_header_hash,
        lower_header_hash=proof.lower_header_hash,
        ordered_records_root=proof.lower_ordered_records_root,
        record_count=proof.lower_record_count,
        start_global_version=proof.lower_start_global_version,
        lower_proposer=proof.lower_proposer,
    ):
        return False
    try:
        leaf_position = source_output_leaf_slot(
            source_tx_index,
            proof.output_index,
        )
    except ValueError:
        return False
    if not verify_sparse_source_output_witness(
        leaf=burn_output_leaf_commitment(proof.output),
        leaf_position=leaf_position,
        witness=proof.merkle_witness,
        expected_root=proof.burn_output_root,
    ):
        return False
    return True


def create_claim_proof(
    *,
    epoch: int,
    output: BurnOutput,
    source_block_height: int,
    previous_certified_checkpoint_hash: str,
    block_hash: str,
    burn_output_root: str,
    source_certificate: MockQuorumCertificate | dict[str, Any],
    merkle_witness: HashWitness,
    ordered_version: int,
    lower_round_index: int,
    previous_lower_header_hash: str,
    lower_header_hash: str,
    lower_ordered_records_root: str,
    lower_record_count: int,
    lower_record_index: int,
    lower_record_witness: HashWitness,
    lower_start_global_version: int,
    lower_proposer: str,
    finality_certificate: MockQuorumCertificate | dict[str, Any],
) -> ClaimProof:
    return ClaimProof(
            epoch=epoch,
            source_shard=output.source_shard,
            dest_shard=output.dest_shard,
            tx_id=output.tx_id,
            output_index=output.output_index,
            receiver=output.receiver,
            amount=output.amount,
            source_block_height=source_block_height,
            previous_certified_checkpoint_hash=previous_certified_checkpoint_hash,
            block_hash=block_hash,
            burn_output_root=burn_output_root,
            source_certificate=mock_quorum_certificate_from_payload(
                source_certificate
            ),
            merkle_witness=merkle_witness,
            ordered_version=ordered_version,
            lower_round_index=lower_round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            lower_header_hash=lower_header_hash,
            lower_ordered_records_root=lower_ordered_records_root,
            lower_record_count=lower_record_count,
            lower_record_index=lower_record_index,
            lower_record_witness=lower_record_witness,
            lower_start_global_version=lower_start_global_version,
            lower_proposer=lower_proposer,
            finality_certificate=mock_quorum_certificate_from_payload(
                finality_certificate
            ),
    )


def transaction_matches_claim_proof(tx: TransactionRecord, proof: ClaimProof) -> bool:
    return (
        tx.source_shard == proof.source_shard
        and tx.dest_shard == proof.dest_shard
        and tx.tx_id == proof.tx_id
        and tx.output_index == proof.output_index
        and tx.receiver == proof.receiver
        and tx.amount == proof.amount
    )


@dataclass(frozen=True)
class PrototypeParams:
    shard_counts: list[int] = field(default_factory=lambda: [4, 16, 64, 128])
    rho_values: list[float] = field(default_factory=lambda: [0.1, 0.3, 0.5])
    arrival_rates: list[float] = field(default_factory=lambda: [20.0, 60.0, 120.0, 240.0, 480.0])
    seeds: list[int] = field(default_factory=lambda: [11, 22, 33, 44, 55])
    protocols: list[str] = field(default_factory=lambda: ["sharder", "baseline"])
    experiment_suite: str = "prototype_grid"
    c_lock: int = 4
    w: int = 4
    T_u: float = 10.0
    T_l: float = 10.0
    mu_n: float = 0.050
    sigma_n: float = 0.010
    proof_verify_sec: float = 0.005
    B_l: int = 40_960
    h: int = 80
    block_tx_capacity: int = 128
    miner_pool_per_shard: int = 8
    driver_tick_sec: float = 0.10
    warmup_sec: float = 20.0
    measure_sec: float = 120.0
    drain_sec: float = 60.0
    time_scale: float = 0.020

    def max_shards(self) -> int:
        return max(self.shard_counts) if self.shard_counts else 1


@dataclass(frozen=True)
class RunCase:
    experiment_suite: str
    system: str
    protocol: str
    N: int
    lambda_tx_per_sec: float
    rho: float
    seed: int
    w: int
    T_u: float
    T_l: float
    mu_n: float
    sigma_n: float
    proof_verify_sec: float
    B_l: int
    h: int
    c_lock: int
    block_tx_capacity: int
    miner_pool_per_shard: int
    driver_tick_sec: float
    warmup_sec: float
    measure_sec: float
    drain_sec: float
    time_scale: float


@dataclass
class TransactionRecord:
    tx_id: int
    created_wall: float
    created_sim: float
    source_shard: int
    dest_shard: int
    cross_shard: bool
    measure: bool
    sender: str = ""
    nonce: int = 0
    receiver: str = ""
    amount: int = 1
    output_index: int = 0
    burn_included_wall: float | None = None
    ordered_wall: float | None = None
    proof_verified_wall: float | None = None
    claim_included_wall: float | None = None
    ordered_version: int | None = None
    source_block_height: int | None = None
    source_previous_certified_checkpoint_hash: str | None = None
    source_tx_index: int | None = None
    source_block_hash: str | None = None
    source_output_root: str | None = None
    claim_key: ClaimKey | None = None
    lock_acquired_wall: float | None = None

    def burn_output(self) -> BurnOutput:
        return BurnOutput(
            source_shard=self.source_shard,
            dest_shard=self.dest_shard,
            tx_id=self.tx_id,
            output_index=self.output_index,
            receiver=self.receiver,
            amount=self.amount,
        )


def transaction_to_payload(tx: TransactionRecord) -> dict[str, Any]:
    return asdict(tx)


def transaction_from_payload(payload: dict[str, Any]) -> TransactionRecord:
    try:
        return TransactionRecord(**dict(payload))
    except (TypeError, ValueError) as exc:
        raise ValueError("Durable outbox transaction payload is malformed.") from exc


def claim_proof_to_payload(proof: ClaimProof) -> dict[str, Any]:
    payload = asdict(proof)
    payload["source_certificate"] = mock_quorum_certificate_to_payload(
        proof.source_certificate
    )
    payload["finality_certificate"] = mock_quorum_certificate_to_payload(
        proof.finality_certificate
    )
    payload["merkle_witness"] = list(proof.merkle_witness)
    payload["lower_record_witness"] = list(proof.lower_record_witness)
    return payload


def claim_proof_from_payload(payload: dict[str, Any]) -> ClaimProof:
    candidate = dict(payload)
    try:
        candidate["merkle_witness"] = hash_witness_from_payload(
            candidate["merkle_witness"],
            expected_depth=SOURCE_OUTPUT_TREE_DEPTH,
        )
        candidate["lower_record_witness"] = hash_witness_from_payload(
            candidate["lower_record_witness"],
            expected_depth=LOWER_SOURCE_RECORD_TREE_DEPTH,
        )
        candidate["source_certificate"] = mock_quorum_certificate_from_payload(
            candidate["source_certificate"]
        )
        candidate["finality_certificate"] = mock_quorum_certificate_from_payload(
            candidate["finality_certificate"]
        )
        return ClaimProof(**candidate)
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        raise ValueError("Durable retained proof payload is malformed.") from exc


def burn_digest_context_is_valid(
    digest: Any,
    *,
    require_source_certificate: bool = True,
) -> bool:
    """Validate the complete source-checkpoint context carried to the lower chain.

    This is deterministic emulator validation. It checks commitments, the
    locally declared ancestry tuple, and the structural 11-of-16 mock source
    certificate; hashes stand in for (and are not called) real signatures.
    """
    if not isinstance(digest, dict):
        return False
    try:
        epoch = digest["epoch"]
        source_shard = digest["source_shard"]
        block_height = digest["block_height"]
        previous_checkpoint = digest["previous_certified_checkpoint_hash"]
        checkpoint_hash = digest["certified_checkpoint_hash"]
        block_hash = digest["block_hash"]
        burn_output_root = digest["burn_output_root"]
        burn_txs_payload = digest["burn_txs"]
        burn_witnesses = digest["burn_witnesses"]
    except KeyError:
        return False
    if (
        type(epoch) is not int
        or epoch <= 0
        or type(source_shard) is not int
        or source_shard < 0
        or type(block_height) is not int
        or block_height <= 0
        or not isinstance(burn_txs_payload, list)
        or not burn_txs_payload
        or not isinstance(burn_witnesses, dict)
        or any(
            not isinstance(value, str) or not is_sha256_hex(value)
            for value in (
                previous_checkpoint,
                checkpoint_hash,
                block_hash,
                burn_output_root,
            )
        )
    ):
        return False
    expected_checkpoint = build_certified_checkpoint_hash(
        epoch=epoch,
        source_shard=source_shard,
        source_block_height=block_height,
        previous_certified_checkpoint_hash=previous_checkpoint,
        block_hash=block_hash,
        burn_output_root=burn_output_root,
    )
    if checkpoint_hash != expected_checkpoint:
        return False
    source_certificate = digest.get("source_certificate")
    if require_source_certificate:
        if not validate_mock_source_certificate(
            source_certificate,
            epoch=epoch,
            source_shard=source_shard,
            certified_checkpoint_hash=checkpoint_hash,
            burn_output_root=burn_output_root,
        ):
            return False
    elif source_certificate is not None and not validate_mock_source_certificate(
        source_certificate,
        epoch=epoch,
        source_shard=source_shard,
        certified_checkpoint_hash=checkpoint_hash,
        burn_output_root=burn_output_root,
    ):
        return False

    burn_txs: list[TransactionRecord] = []
    for payload in burn_txs_payload:
        try:
            tx = (
                payload
                if isinstance(payload, TransactionRecord)
                else transaction_from_payload(payload)
            )
        except (TypeError, ValueError):
            return False
        if not isinstance(tx, TransactionRecord):
            return False
        burn_txs.append(tx)

    positioned_leaves: dict[int, str] = {}
    leaves_by_claim_key: dict[str, tuple[int, str]] = {}
    for tx in burn_txs:
        if (
            tx.source_shard != source_shard
            or not tx.cross_shard
            or tx.source_block_height != block_height
            or tx.source_previous_certified_checkpoint_hash != previous_checkpoint
            or tx.source_block_hash != block_hash
            or tx.source_output_root != burn_output_root
            or type(tx.source_tx_index) is not int
        ):
            return False
        try:
            leaf_position = source_output_leaf_slot(
                tx.source_tx_index,
                tx.output_index,
            )
            leaf = burn_output_leaf_commitment(tx.burn_output())
        except ValueError:
            return False
        if leaf_position in positioned_leaves:
            return False
        positioned_leaves[leaf_position] = leaf
        leaves_by_claim_key[tx.burn_output().claim_key] = (leaf_position, leaf)
    try:
        rebuilt_root, _levels = build_sparse_source_output_tree(positioned_leaves)
    except ValueError:
        return False
    if rebuilt_root != burn_output_root:
        return False

    expected_claim_keys = {tx.burn_output().claim_key for tx in burn_txs}
    if set(map(str, burn_witnesses)) != expected_claim_keys:
        return False
    for tx in burn_txs:
        witness_payload = burn_witnesses.get(tx.burn_output().claim_key)
        if not isinstance(witness_payload, dict) or set(witness_payload) != {"path"}:
            return False
        try:
            witness = hash_witness_from_payload(
                witness_payload["path"],
                expected_depth=SOURCE_OUTPUT_TREE_DEPTH,
            )
        except (KeyError, TypeError, ValueError):
            return False
        leaf_position, leaf = leaves_by_claim_key[tx.burn_output().claim_key]
        if not verify_sparse_source_output_witness(
            leaf=leaf,
            leaf_position=leaf_position,
            witness=witness,
            expected_root=burn_output_root,
        ):
            return False
    return True


def ordered_burn_lower_context_is_valid(message: Any) -> bool:
    """Validate lower header/FC/list membership for one ordered source record."""
    if not isinstance(message, dict):
        return False
    try:
        epoch = message["epoch"]
        checkpoint_hash = message["certified_checkpoint_hash"]
        ordered_version = message["ordered_version"]
        lower_round_index = message["lower_round_index"]
        previous_lower_header_hash = message["previous_lower_header_hash"]
        lower_header_hash = message["lower_header_hash"]
        ordered_records_root = message["ordered_records_root"]
        record_count = message["record_count"]
        record_index = message["record_index"]
        record_witness = hash_witness_from_payload(
            message["record_witness"],
            expected_depth=LOWER_SOURCE_RECORD_TREE_DEPTH,
        )
        start_global_version = message["start_global_version"]
        lower_proposer = message["lower_proposer"]
        finality_certificate = message["finality_certificate"]
    except (KeyError, TypeError, ValueError):
        return False
    if (
        type(epoch) is not int
        or type(ordered_version) is not int
        or type(lower_round_index) is not int
        or type(record_count) is not int
        or type(record_index) is not int
        or type(start_global_version) is not int
        or not isinstance(checkpoint_hash, str)
        or not isinstance(previous_lower_header_hash, str)
        or not isinstance(lower_header_hash, str)
        or not isinstance(ordered_records_root, str)
        or not isinstance(lower_proposer, str)
        or record_count <= 0
        or record_count > LOWER_SOURCE_RECORD_CAPACITY
        or not 0 <= record_index < record_count
        or ordered_version != start_global_version + record_index
    ):
        return False
    try:
        source_leaf = build_ordered_source_record_commitment(
            scid=checkpoint_hash
        )
    except ValueError:
        return False
    return (
        verify_lower_ordered_record_witness(
            leaf=source_leaf,
            record_index=record_index,
            witness=record_witness,
            expected_root=ordered_records_root,
        )
        and validate_finality_certificate(
            finality_certificate,
            epoch=epoch,
            lower_round_index=lower_round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            lower_header_hash=lower_header_hash,
            ordered_records_root=ordered_records_root,
            record_count=record_count,
            start_global_version=start_global_version,
            lower_proposer=lower_proposer,
        )
    )


@dataclass(frozen=True)
class PendingClaim:
    """Volatile reservation created after proof validation but before block commit."""

    proof: ClaimProof
    tx: TransactionRecord
    source_tx_index: int
    verified_wall: float
    claim_request_id: str | None = None


class DestinationLedger:
    """Atomic consumed-key and receiver-balance state for one destination shard.

    Reservations are intentionally not stored here.  With ``storage_path`` set,
    a successful destination-block transition writes balances and consumed
    receipts in one replace operation.  A restart therefore observes either the
    whole transition or none of it; a pre-commit reservation can safely be
    retried.
    """

    SCHEMA_VERSION = "destination-ledger-v2"

    def __init__(self, shard_id: int, storage_path: Path | None = None):
        self.shard_id = shard_id
        self.storage_path = storage_path
        self.lock = threading.Lock()
        self.balances: dict[str, int] = {}
        self.consumed_receipts: dict[str, dict[str, Any]] = {}
        if self.storage_path is not None and self.storage_path.exists():
            self._load()

    @staticmethod
    def encode_claim_key(claim_key: ClaimKey) -> str:
        if not is_sha256_hex(claim_key):
            raise ValueError("Claim key must be an H(source_shard||txid||output_index) digest.")
        return claim_key

    @staticmethod
    def decode_claim_key(encoded: str) -> ClaimKey:
        if not is_sha256_hex(encoded):
            raise ValueError(f"Invalid persisted claim key: {encoded!r}")
        return encoded

    @property
    def consumed_keys(self) -> set[ClaimKey]:
        with self.lock:
            return {
                self.decode_claim_key(encoded)
                for encoded in self.consumed_receipts
            }

    @property
    def total_credited(self) -> int:
        with self.lock:
            return sum(self.balances.values())

    @property
    def persistent_storage_bytes(self) -> int:
        if self.storage_path is None or not self.storage_path.exists():
            return 0
        return self.storage_path.stat().st_size

    def balance_of(self, receiver: str) -> int:
        with self.lock:
            return self.balances.get(receiver, 0)

    def is_consumed(self, claim_key: ClaimKey) -> bool:
        encoded = self.encode_claim_key(claim_key)
        with self.lock:
            return encoded in self.consumed_receipts

    def state_commitment(self) -> str:
        with self.lock:
            return self.commitment_for_state(
                self.balances,
                self.consumed_receipts,
            )

    def commitment_for_state(
        self,
        balances: dict[str, int],
        consumed_receipts: dict[str, dict[str, Any]],
    ) -> str:
        return commitment_hash(
            "destination-ledger-state-v1",
            {
                "shard_id": self.shard_id,
                "balances": balances,
                "consumed_receipts": consumed_receipts,
            },
        )

    def _load(self) -> None:
        assert self.storage_path is not None
        payload = json.loads(self.storage_path.read_text(encoding="utf-8"))
        if payload.get("schema_version") != self.SCHEMA_VERSION:
            raise ValueError("Unsupported destination-ledger schema version.")
        if int(payload.get("shard_id", -1)) != self.shard_id:
            raise ValueError("Destination-ledger shard identifier does not match.")

        balances = payload.get("balances")
        receipts = payload.get("consumed_receipts")
        if not isinstance(balances, dict) or not isinstance(receipts, dict):
            raise ValueError("Destination-ledger state is malformed.")
        loaded_balances = {str(key): int(value) for key, value in balances.items()}
        if any(value < 0 for value in loaded_balances.values()):
            raise ValueError("Destination-ledger contains a negative balance.")
        expected_balances: dict[str, int] = {}
        for encoded, receipt in receipts.items():
            decoded_key = self.decode_claim_key(str(encoded))
            if not isinstance(receipt, dict):
                raise ValueError("Destination-ledger receipt is malformed.")
            try:
                persisted_output = BurnOutput(
                    source_shard=int(receipt["source_shard"]),
                    dest_shard=int(receipt["dest_shard"]),
                    tx_id=int(receipt["tx_id"]),
                    output_index=int(receipt["output_index"]),
                    receiver=str(receipt["receiver"]),
                    amount=int(receipt["amount"]),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Destination-ledger receipt fields are malformed.") from exc
            if (
                persisted_output.claim_key != decoded_key
                or persisted_output.dest_shard != self.shard_id
                or persisted_output.amount <= 0
                or not persisted_output.receiver
            ):
                raise ValueError("Destination-ledger receipt violates claim invariants.")
            expected_balances[persisted_output.receiver] = (
                expected_balances.get(persisted_output.receiver, 0)
                + persisted_output.amount
            )
        if expected_balances != loaded_balances:
            raise ValueError("Destination-ledger balances do not match committed receipts.")

        self.balances = loaded_balances
        self.consumed_receipts = {
            str(encoded): dict(receipt) for encoded, receipt in receipts.items()
        }

    def _persist_candidate(
        self,
        balances: dict[str, int],
        consumed_receipts: dict[str, dict[str, Any]],
    ) -> None:
        if self.storage_path is None:
            return
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = self.storage_path.with_name(
            f"{self.storage_path.name}.tmp-{os.getpid()}-{threading.get_ident()}"
        )
        payload = {
            "schema_version": self.SCHEMA_VERSION,
            "shard_id": self.shard_id,
            "balances": balances,
            "consumed_receipts": consumed_receipts,
        }
        try:
            with temporary_path.open("w", encoding="utf-8", newline="\n") as handle:
                json.dump(payload, handle, sort_keys=True, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_path, self.storage_path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def _prepare_claims(
        self,
        claims: list[PendingClaim],
        *,
        destination_block_height: int,
        destination_block_hash: str,
    ) -> tuple[
        list[PendingClaim],
        list[PendingClaim],
        dict[str, int],
        dict[str, dict[str, Any]],
    ]:
        if destination_block_height <= 0 or not is_sha256_hex(destination_block_hash):
            raise ValueError("Destination block context is invalid.")

        candidate_balances = dict(self.balances)
        candidate_receipts = {
            key: dict(value) for key, value in self.consumed_receipts.items()
        }
        committed: list[PendingClaim] = []
        duplicates: list[PendingClaim] = []
        seen_in_batch: set[str] = set()

        for pending in claims:
            proof = pending.proof
            if proof.dest_shard != self.shard_id or proof.amount <= 0:
                raise ValueError("Claim does not belong to this destination ledger.")
            encoded = self.encode_claim_key(proof.claim_key)
            if encoded in candidate_receipts or encoded in seen_in_batch:
                duplicates.append(pending)
                continue

            seen_in_batch.add(encoded)
            candidate_balances[proof.receiver] = (
                candidate_balances.get(proof.receiver, 0) + proof.amount
            )
            candidate_receipts[encoded] = {
                "epoch": proof.epoch,
                "source_shard": proof.source_shard,
                "dest_shard": proof.dest_shard,
                "tx_id": proof.tx_id,
                "output_index": proof.output_index,
                "receiver": proof.receiver,
                "amount": proof.amount,
                "source_block_height": proof.source_block_height,
                "source_tx_index": pending.source_tx_index,
                "source_block_hash": proof.block_hash,
                "source_output_root": proof.burn_output_root,
                "burn_output_root": proof.burn_output_root,
                "ordered_version": proof.ordered_version,
                "lower_round_index": proof.lower_round_index,
                "finality_certificate": mock_quorum_certificate_to_payload(
                    proof.finality_certificate
                ),
                "destination_block_height": destination_block_height,
                "destination_block_hash": destination_block_hash,
            }
            committed.append(pending)
        return committed, duplicates, candidate_balances, candidate_receipts

    def prepare_claims(
        self,
        claims: list[PendingClaim],
        *,
        destination_block_height: int,
        destination_block_hash: str,
    ) -> tuple[
        list[PendingClaim],
        list[PendingClaim],
        dict[str, int],
        dict[str, dict[str, Any]],
    ]:
        """Build a destination candidate without consuming or crediting state."""
        with self.lock:
            return self._prepare_claims(
                claims,
                destination_block_height=destination_block_height,
                destination_block_hash=destination_block_hash,
            )

    def install_candidate(
        self,
        balances: dict[str, int],
        consumed_receipts: dict[str, dict[str, Any]],
    ) -> None:
        with self.lock:
            self.balances = balances
            self.consumed_receipts = consumed_receipts

    def commit_claims(
        self,
        claims: list[PendingClaim],
        *,
        destination_block_height: int,
        destination_block_hash: str,
    ) -> tuple[list[PendingClaim], list[PendingClaim]]:
        """Atomically consume keys and credit balances for one destination block."""
        with self.lock:
            committed, duplicates, candidate_balances, candidate_receipts = (
                self._prepare_claims(
                    claims,
                    destination_block_height=destination_block_height,
                    destination_block_hash=destination_block_hash,
                )
            )
            # The durable replace happens before either in-memory mapping changes.
            # Readers therefore see the old pair or the complete new pair.
            self._persist_candidate(candidate_balances, candidate_receipts)
            self.balances = candidate_balances
            self.consumed_receipts = candidate_receipts
            return committed, duplicates


class SourceLedger:
    """Persistent source account state with atomic debit-and-output creation."""

    SCHEMA_VERSION = "source-ledger-v1"
    DEFAULT_GENESIS_BALANCE = 1_000_000

    def __init__(self, shard_id: int, storage_path: Path | None = None):
        self.shard_id = shard_id
        self.storage_path = storage_path
        self.lock = threading.Lock()
        self.accounts: dict[str, dict[str, int]] = {}
        self.burn_receipts: dict[ClaimKey, dict[str, Any]] = {}
        if self.storage_path is not None and self.storage_path.exists():
            self._load()

    @property
    def persistent_storage_bytes(self) -> int:
        if self.storage_path is None or not self.storage_path.exists():
            return 0
        return self.storage_path.stat().st_size

    @property
    def total_balance(self) -> int:
        with self.lock:
            return sum(account["balance"] for account in self.accounts.values())

    def balance_of(self, sender: str) -> int:
        with self.lock:
            account = self.accounts.get(sender)
            return account["balance"] if account is not None else 0

    def next_nonce_of(self, sender: str) -> int:
        with self.lock:
            account = self.accounts.get(sender)
            return account["next_nonce"] if account is not None else 0

    def is_burned(self, claim_key: ClaimKey) -> bool:
        with self.lock:
            return claim_key in self.burn_receipts

    def register_genesis_account(
        self,
        sender: str,
        balance: int = DEFAULT_GENESIS_BALANCE,
    ) -> None:
        if not sender or balance < 0:
            raise ValueError("Genesis source account is invalid.")
        with self.lock:
            if sender not in self.accounts:
                self.accounts[sender] = {
                    "genesis_balance": balance,
                    "balance": balance,
                    "next_nonce": 0,
                }

    def state_commitment(self) -> str:
        with self.lock:
            return self.commitment_for_state(
                self.accounts,
                self.burn_receipts,
            )

    def commitment_for_state(
        self,
        accounts: dict[str, dict[str, int]],
        burn_receipts: dict[ClaimKey, dict[str, Any]],
    ) -> str:
        return commitment_hash(
            "source-ledger-state-v1",
            {
                "shard_id": self.shard_id,
                "accounts": accounts,
                "burn_receipts": burn_receipts,
            },
        )

    def _evaluate_burns(
        self,
        transactions: list[TransactionRecord],
    ) -> tuple[
        list[TransactionRecord],
        list[tuple[TransactionRecord, str]],
        dict[str, dict[str, int]],
    ]:
        candidate_accounts = {
            sender: dict(account) for sender, account in self.accounts.items()
        }
        seen_keys = set(self.burn_receipts)
        accepted: list[TransactionRecord] = []
        rejected: list[tuple[TransactionRecord, str]] = []

        for tx in transactions:
            reason: str | None = None
            if tx.source_shard != self.shard_id or not tx.cross_shard:
                reason = "wrong-source-shard"
            elif not tx.sender:
                reason = "missing-sender"
            elif type(tx.nonce) is not int or tx.nonce < 0:
                reason = "invalid-nonce"
            elif type(tx.amount) is not int or tx.amount <= 0:
                reason = "invalid-amount"
            elif (
                type(tx.source_tx_index) is not int
                or not 0 <= tx.source_tx_index < SOURCE_TX_INDEX_LIMIT
                or type(tx.output_index) is not int
                or not 0 <= tx.output_index < SOURCE_OUTPUTS_PER_TRANSACTION
            ):
                reason = "unsupported-output-position"
            elif not tx.receiver or tx.dest_shard == tx.source_shard:
                reason = "invalid-destination-output"

            account = candidate_accounts.get(tx.sender)
            output = tx.burn_output()
            if reason is None and account is None:
                reason = "unknown-sender"
            elif reason is None and output.claim_key in seen_keys:
                reason = "duplicate-burn-output"
            elif reason is None and tx.nonce != account["next_nonce"]:
                reason = "nonce-mismatch"
            elif reason is None and account["balance"] < tx.amount:
                reason = "insufficient-balance"

            if reason is not None:
                rejected.append((tx, reason))
                continue

            account["balance"] -= tx.amount
            account["next_nonce"] += 1
            seen_keys.add(output.claim_key)
            accepted.append(tx)

        return accepted, rejected, candidate_accounts

    def validate_burns(
        self,
        transactions: list[TransactionRecord],
    ) -> tuple[list[TransactionRecord], list[tuple[TransactionRecord, str]]]:
        with self.lock:
            accepted, rejected, _ = self._evaluate_burns(transactions)
            return accepted, rejected

    def _persist_candidate(
        self,
        accounts: dict[str, dict[str, int]],
        burn_receipts: dict[ClaimKey, dict[str, Any]],
    ) -> None:
        if self.storage_path is None:
            return
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = self.storage_path.with_name(
            f"{self.storage_path.name}.tmp-{os.getpid()}-{threading.get_ident()}"
        )
        payload = {
            "schema_version": self.SCHEMA_VERSION,
            "shard_id": self.shard_id,
            "accounts": accounts,
            "burn_receipts": burn_receipts,
        }
        try:
            with temporary_path.open("w", encoding="utf-8", newline="\n") as handle:
                json.dump(payload, handle, sort_keys=True, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_path, self.storage_path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def _load(self) -> None:
        assert self.storage_path is not None
        payload = json.loads(self.storage_path.read_text(encoding="utf-8"))
        if payload.get("schema_version") != self.SCHEMA_VERSION:
            raise ValueError("Unsupported source-ledger schema version.")
        if int(payload.get("shard_id", -1)) != self.shard_id:
            raise ValueError("Source-ledger shard identifier does not match.")
        accounts = payload.get("accounts")
        receipts = payload.get("burn_receipts")
        if not isinstance(accounts, dict) or not isinstance(receipts, dict):
            raise ValueError("Source-ledger state is malformed.")

        loaded_accounts: dict[str, dict[str, int]] = {}
        for sender, account in accounts.items():
            if not isinstance(account, dict):
                raise ValueError("Source-ledger account is malformed.")
            try:
                loaded_account = {
                    "genesis_balance": int(account["genesis_balance"]),
                    "balance": int(account["balance"]),
                    "next_nonce": int(account["next_nonce"]),
                }
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Source-ledger account fields are malformed.") from exc
            if (
                loaded_account["genesis_balance"] < 0
                or loaded_account["balance"] < 0
                or loaded_account["next_nonce"] < 0
            ):
                raise ValueError("Source-ledger account contains an invalid value.")
            loaded_accounts[str(sender)] = loaded_account

        loaded_receipts: dict[ClaimKey, dict[str, Any]] = {}
        debits_by_sender: dict[str, int] = {}
        burns_by_sender: dict[str, int] = {}
        for claim_key, receipt in receipts.items():
            if not is_sha256_hex(str(claim_key)) or not isinstance(receipt, dict):
                raise ValueError("Source-ledger burn receipt is malformed.")
            try:
                output = BurnOutput(
                    source_shard=int(receipt["source_shard"]),
                    dest_shard=int(receipt["dest_shard"]),
                    tx_id=int(receipt["tx_id"]),
                    output_index=int(receipt["output_index"]),
                    receiver=str(receipt["receiver"]),
                    amount=int(receipt["amount"]),
                )
                sender = str(receipt["sender"])
                nonce = int(receipt["nonce"])
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Source-ledger burn receipt fields are malformed.") from exc
            if (
                output.source_shard != self.shard_id
                or output.claim_key != claim_key
                or output.amount <= 0
                or not 0 <= output.output_index < SOURCE_OUTPUTS_PER_TRANSACTION
                or sender not in loaded_accounts
                or nonce < 0
            ):
                raise ValueError("Source-ledger burn receipt violates invariants.")
            debits_by_sender[sender] = debits_by_sender.get(sender, 0) + output.amount
            burns_by_sender[sender] = burns_by_sender.get(sender, 0) + 1
            loaded_receipts[str(claim_key)] = dict(receipt)

        for sender, account in loaded_accounts.items():
            if account["balance"] != account["genesis_balance"] - debits_by_sender.get(sender, 0):
                raise ValueError("Source-ledger balance does not match burn receipts.")
            if account["next_nonce"] != burns_by_sender.get(sender, 0):
                raise ValueError("Source-ledger nonce does not match burn receipts.")

        self.accounts = loaded_accounts
        self.burn_receipts = loaded_receipts

    def _prepare_burns(
        self,
        transactions: list[TransactionRecord],
        *,
        source_block_height: int,
        source_block_hash: str,
    ) -> tuple[
        list[TransactionRecord],
        list[tuple[TransactionRecord, str]],
        dict[str, dict[str, int]],
        dict[ClaimKey, dict[str, Any]],
    ]:
        if source_block_height <= 0 or not is_sha256_hex(source_block_hash):
            raise ValueError("Source block context is invalid.")
        accepted, rejected, candidate_accounts = self._evaluate_burns(transactions)
        candidate_receipts = {
            key: dict(value) for key, value in self.burn_receipts.items()
        }
        for tx in accepted:
            output = tx.burn_output()
            candidate_receipts[output.claim_key] = {
                "source_shard": output.source_shard,
                "dest_shard": output.dest_shard,
                "tx_id": output.tx_id,
                "output_index": output.output_index,
                "sender": tx.sender,
                "nonce": tx.nonce,
                "receiver": output.receiver,
                "amount": output.amount,
                "source_block_height": source_block_height,
                "source_block_hash": source_block_hash,
            }
        return accepted, rejected, candidate_accounts, candidate_receipts

    def prepare_burns(
        self,
        transactions: list[TransactionRecord],
        *,
        source_block_height: int,
        source_block_hash: str,
    ) -> tuple[
        list[TransactionRecord],
        list[tuple[TransactionRecord, str]],
        dict[str, dict[str, int]],
        dict[ClaimKey, dict[str, Any]],
    ]:
        """Build a source candidate without debiting or creating outputs."""
        with self.lock:
            return self._prepare_burns(
                transactions,
                source_block_height=source_block_height,
                source_block_hash=source_block_hash,
            )

    def install_candidate(
        self,
        accounts: dict[str, dict[str, int]],
        burn_receipts: dict[ClaimKey, dict[str, Any]],
    ) -> None:
        with self.lock:
            self.accounts = accounts
            self.burn_receipts = burn_receipts

    def commit_burns(
        self,
        transactions: list[TransactionRecord],
        *,
        source_block_height: int,
        source_block_hash: str,
    ) -> list[TransactionRecord]:
        """Atomically debit source accounts and create immutable burn receipts."""
        if not transactions:
            return []

        with self.lock:
            accepted, rejected, candidate_accounts, candidate_receipts = (
                self._prepare_burns(
                    transactions,
                    source_block_height=source_block_height,
                    source_block_hash=source_block_hash,
                )
            )
            if rejected or len(accepted) != len(transactions):
                reasons = ",".join(reason for _, reason in rejected)
                raise ValueError(f"Source burn set changed after validation: {reasons}")
            self._persist_candidate(candidate_accounts, candidate_receipts)
            self.accounts = candidate_accounts
            self.burn_receipts = candidate_receipts
            return accepted


class AtomicShardStateStore:
    """One durable transaction boundary for all source and destination state.

    A shard block is represented by one JSON document and published with one
    ``os.replace``.  Source-account debits/burn outputs and destination
    consumed-key/balance updates therefore cannot become durably visible as
    different halves of the same block.
    """

    SCHEMA_VERSION = "atomic-shard-state-v8"

    def __init__(self, shard_id: int, storage_path: Path | None = None):
        self.shard_id = shard_id
        self.storage_path = storage_path
        self.lock = threading.Lock()
        self.destination_balances: dict[str, int] = {}
        self.destination_receipts: dict[str, dict[str, Any]] = {}
        self.source_accounts: dict[str, dict[str, int]] = {}
        self.source_burn_receipts: dict[ClaimKey, dict[str, Any]] = {}
        self.source_proof_records: dict[ClaimKey, dict[str, Any]] = {}
        self.claim_request_waiters: dict[str, dict[str, Any]] = {}
        self.outbox_records: dict[str, dict[str, Any]] = {}
        self.persistence_call_count = 0
        self.persistence_bytes_written = 0
        self.persistence_fsync_wall_sec = 0.0
        self.block_height = 0
        self.last_block_hash: str | None = stable_hash_hex(
            f"genesis-block|shard|{shard_id}"
        )
        self.state_root = stable_hash_hex(f"genesis|shard|{shard_id}")
        self.certified_checkpoint_hash = genesis_certified_checkpoint_hash(
            EMULATOR_EPOCH,
            shard_id,
        )
        self.epoch_control: dict[str, Any] = {
            "current_epoch": EMULATOR_EPOCH,
            "phase": "ACTIVE",
            "freeze_cutoff_height": None,
            "sealed": False,
            "eoc": None,
            "last_transition": None,
        }
        if self.storage_path is not None and self.storage_path.exists():
            self._load()

    @property
    def persistent_storage_bytes(self) -> int:
        if self.storage_path is None or not self.storage_path.exists():
            return 0
        return self.storage_path.stat().st_size

    @property
    def destination_persistent_storage_bytes(self) -> int:
        """Logical serialized bytes of the destination component, excluding envelope."""
        if self.storage_path is None or not self.storage_path.exists():
            return 0
        with self.lock:
            return len(
                canonical_json(
                    {
                        "balances": self.destination_balances,
                        "consumed_receipts": self.destination_receipts,
                    }
                ).encode("utf-8")
            )

    @property
    def source_persistent_storage_bytes(self) -> int:
        """Logical serialized bytes of the source component, excluding envelope."""
        if self.storage_path is None or not self.storage_path.exists():
            return 0
        with self.lock:
            return len(
                canonical_json(
                    {
                        "accounts": self.source_accounts,
                        "burn_receipts": self.source_burn_receipts,
                        "proof_records": self.source_proof_records,
                        "claim_request_waiters": self.claim_request_waiters,
                        "outbox_records": self.outbox_records,
                    }
                ).encode("utf-8")
            )

    def _validate_destination_state(
        self,
        balances: Any,
        receipts: Any,
    ) -> tuple[dict[str, int], dict[str, dict[str, Any]]]:
        if not isinstance(balances, dict) or not isinstance(receipts, dict):
            raise ValueError("Atomic shard destination state is malformed.")
        try:
            loaded_balances = {str(key): int(value) for key, value in balances.items()}
        except (TypeError, ValueError) as exc:
            raise ValueError("Atomic shard destination balance is malformed.") from exc
        if any(value < 0 for value in loaded_balances.values()):
            raise ValueError("Atomic shard state contains a negative destination balance.")

        expected_balances: dict[str, int] = {}
        loaded_receipts: dict[str, dict[str, Any]] = {}
        for encoded, receipt in receipts.items():
            decoded_key = DestinationLedger.decode_claim_key(str(encoded))
            if not isinstance(receipt, dict):
                raise ValueError("Atomic shard destination receipt is malformed.")
            try:
                output = BurnOutput(
                    source_shard=int(receipt["source_shard"]),
                    dest_shard=int(receipt["dest_shard"]),
                    tx_id=int(receipt["tx_id"]),
                    output_index=int(receipt["output_index"]),
                    receiver=str(receipt["receiver"]),
                    amount=int(receipt["amount"]),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    "Atomic shard destination receipt fields are malformed."
                ) from exc
            if (
                output.claim_key != decoded_key
                or output.dest_shard != self.shard_id
                or output.amount <= 0
                or not output.receiver
            ):
                raise ValueError("Atomic shard destination receipt violates invariants.")
            expected_balances[output.receiver] = (
                expected_balances.get(output.receiver, 0) + output.amount
            )
            loaded_receipts[decoded_key] = dict(receipt)
        if expected_balances != loaded_balances:
            raise ValueError(
                "Atomic shard destination balances do not match committed receipts."
            )
        return loaded_balances, loaded_receipts

    def _validate_source_state(
        self,
        accounts: Any,
        receipts: Any,
        proof_records: Any,
    ) -> tuple[
        dict[str, dict[str, int]],
        dict[ClaimKey, dict[str, Any]],
        dict[ClaimKey, dict[str, Any]],
    ]:
        if (
            not isinstance(accounts, dict)
            or not isinstance(receipts, dict)
            or not isinstance(proof_records, dict)
        ):
            raise ValueError("Atomic shard source state is malformed.")

        loaded_accounts: dict[str, dict[str, int]] = {}
        for sender, account in accounts.items():
            if not isinstance(account, dict):
                raise ValueError("Atomic shard source account is malformed.")
            try:
                loaded_account = {
                    "genesis_balance": int(account["genesis_balance"]),
                    "balance": int(account["balance"]),
                    "next_nonce": int(account["next_nonce"]),
                }
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Atomic shard source account fields are malformed.") from exc
            if (
                loaded_account["genesis_balance"] < 0
                or loaded_account["balance"] < 0
                or loaded_account["next_nonce"] < 0
            ):
                raise ValueError("Atomic shard source account contains an invalid value.")
            loaded_accounts[str(sender)] = loaded_account

        loaded_receipts: dict[ClaimKey, dict[str, Any]] = {}
        debits_by_sender: dict[str, int] = {}
        burns_by_sender: dict[str, int] = {}
        seen_nonces_by_sender: dict[str, set[int]] = {}
        for claim_key, receipt in receipts.items():
            if not is_sha256_hex(str(claim_key)) or not isinstance(receipt, dict):
                raise ValueError("Atomic shard source burn receipt is malformed.")
            try:
                output = BurnOutput(
                    source_shard=int(receipt["source_shard"]),
                    dest_shard=int(receipt["dest_shard"]),
                    tx_id=int(receipt["tx_id"]),
                    output_index=int(receipt["output_index"]),
                    receiver=str(receipt["receiver"]),
                    amount=int(receipt["amount"]),
                )
                sender = str(receipt["sender"])
                nonce = int(receipt["nonce"])
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    "Atomic shard source burn receipt fields are malformed."
                ) from exc
            if (
                output.source_shard != self.shard_id
                or output.claim_key != claim_key
                or output.amount <= 0
                or sender not in loaded_accounts
                or nonce < 0
            ):
                raise ValueError("Atomic shard source burn receipt violates invariants.")
            sender_nonces = seen_nonces_by_sender.setdefault(sender, set())
            if nonce in sender_nonces:
                raise ValueError("Atomic shard source state repeats an account nonce.")
            sender_nonces.add(nonce)
            debits_by_sender[sender] = debits_by_sender.get(sender, 0) + output.amount
            burns_by_sender[sender] = burns_by_sender.get(sender, 0) + 1
            loaded_receipts[str(claim_key)] = dict(receipt)

        for sender, account in loaded_accounts.items():
            if account["balance"] != (
                account["genesis_balance"] - debits_by_sender.get(sender, 0)
            ):
                raise ValueError("Atomic shard source balance does not match burn receipts.")
            expected_nonce = burns_by_sender.get(sender, 0)
            if account["next_nonce"] != expected_nonce:
                raise ValueError("Atomic shard source nonce does not match burn receipts.")
            if seen_nonces_by_sender.get(sender, set()) != set(range(expected_nonce)):
                raise ValueError("Atomic shard source receipt nonces are not contiguous.")

        loaded_proof_records: dict[ClaimKey, dict[str, Any]] = {}
        for claim_key, record in proof_records.items():
            encoded_key = str(claim_key)
            try:
                source_block_height = record["source_block_height"]
                source_block_hash = record["source_block_hash"]
                previous_checkpoint = record[
                    "previous_certified_checkpoint_hash"
                ]
                checkpoint_hash = record["certified_checkpoint_hash"]
                burn_output_root = record["burn_output_root"]
                record_epoch = record["epoch"]
                source_tx_index = record["source_tx_index"]
            except (KeyError, TypeError):
                raise ValueError(
                    "Atomic shard source proof record lacks checkpoint context."
                ) from None
            if (
                encoded_key not in loaded_receipts
                or not isinstance(record, dict)
                or str(record.get("claim_key", "")) != encoded_key
                or record.get("proof_status")
                not in {
                    OUTPUT_TENTATIVE,
                    OUTPUT_SOURCE_CERTIFIED,
                    OUTPUT_LOWER_FINALIZED,
                    OUTPUT_CLAIMED,
                }
                or type(source_block_height) is not int
                or source_block_height <= 0
                or type(record_epoch) is not int
                or record_epoch <= 0
                or type(source_tx_index) is not int
                or not 0 <= source_tx_index < SOURCE_TX_INDEX_LIMIT
                or any(
                    not isinstance(value, str) or not is_sha256_hex(value)
                    for value in (
                        source_block_hash,
                        previous_checkpoint,
                        checkpoint_hash,
                        burn_output_root,
                    )
                )
            ):
                raise ValueError("Atomic shard source proof record violates invariants.")
            expected_checkpoint = build_certified_checkpoint_hash(
                epoch=record_epoch,
                source_shard=self.shard_id,
                source_block_height=source_block_height,
                previous_certified_checkpoint_hash=previous_checkpoint,
                block_hash=source_block_hash,
                burn_output_root=burn_output_root,
            )
            if checkpoint_hash != expected_checkpoint:
                raise ValueError("Source proof checkpoint ancestry is inconsistent.")
            try:
                receipt = loaded_receipts[encoded_key]
                retained_output = BurnOutput(
                    source_shard=int(receipt["source_shard"]),
                    dest_shard=int(receipt["dest_shard"]),
                    tx_id=int(receipt["tx_id"]),
                    output_index=int(receipt["output_index"]),
                    receiver=str(receipt["receiver"]),
                    amount=int(receipt["amount"]),
                )
                leaf_position = source_output_leaf_slot(
                    source_tx_index,
                    retained_output.output_index,
                )
                retained_witness = hash_witness_from_payload(
                    record["merkle_witness"],
                    expected_depth=SOURCE_OUTPUT_TREE_DEPTH,
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    "Source proof record has malformed fixed-depth material."
                ) from exc
            if not verify_sparse_source_output_witness(
                leaf=burn_output_leaf_commitment(
                    retained_output,
                ),
                leaf_position=leaf_position,
                witness=retained_witness,
                expected_root=burn_output_root,
            ):
                raise ValueError("Source proof record witness does not bind its root.")
            is_receipted = record["proof_status"] == OUTPUT_CLAIMED
            if record.get("destination_receipt_verified") is not is_receipted:
                raise ValueError("Source proof receipt status is inconsistent.")
            if record["proof_status"] in {
                OUTPUT_SOURCE_CERTIFIED,
                OUTPUT_LOWER_FINALIZED,
                OUTPUT_CLAIMED,
            } and not validate_mock_source_certificate(
                record.get("source_certificate"),
                epoch=record_epoch,
                source_shard=self.shard_id,
                certified_checkpoint_hash=checkpoint_hash,
                burn_output_root=burn_output_root,
            ):
                raise ValueError("Source-certified output lacks a valid source certificate.")
            if record["proof_status"] in {
                OUTPUT_LOWER_FINALIZED,
                OUTPUT_CLAIMED,
            }:
                try:
                    retained_proof = claim_proof_from_payload(record["claim_proof"])
                except (KeyError, TypeError, ValueError) as exc:
                    raise ValueError(
                        "Finalized source proof metadata is incomplete."
                    ) from exc
                if (
                    retained_proof.claim_key != encoded_key
                    or not validate_claim_proof(
                        retained_proof,
                        retained_proof.dest_shard,
                        source_tx_index=source_tx_index,
                    )
                    or record.get("proof_material_commitment")
                    != build_proof_material_commitment(retained_proof)
                    or record.get("finality_certificate")
                    != mock_quorum_certificate_to_payload(
                        retained_proof.finality_certificate
                    )
                ):
                    raise ValueError("Finalized source proof metadata is invalid.")
            loaded_proof_records[encoded_key] = dict(record)
        if set(loaded_proof_records) != set(loaded_receipts):
            raise ValueError("Every retained source output requires one proof record.")
        return loaded_accounts, loaded_receipts, loaded_proof_records

    @staticmethod
    def claim_request_waiter_key(request_id: str, claim_key: ClaimKey) -> str:
        return f"{request_id}:{claim_key}"

    def _validate_claim_request_waiters(
        self,
        waiters: Any,
        proof_records: dict[ClaimKey, dict[str, Any]],
        burn_receipts: dict[ClaimKey, dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        if not isinstance(waiters, dict):
            raise ValueError("Atomic shard claim-request waiters are malformed.")
        loaded: dict[str, dict[str, Any]] = {}
        for waiter_key, raw_waiter in waiters.items():
            if not isinstance(raw_waiter, dict):
                raise ValueError("Atomic shard claim-request waiter is malformed.")
            try:
                request_id = str(raw_waiter["request_id"])
                request_auth = str(raw_waiter["request_auth"])
                locator = claim_request_locator_payload(
                    source_shard=int(raw_waiter["source_shard"]),
                    source_checkpoint_height=int(
                        raw_waiter["source_checkpoint_height"]
                    ),
                    source_tx_index=int(raw_waiter["source_tx_index"]),
                    output_index=int(raw_waiter["output_index"]),
                    claim_key=str(raw_waiter["claim_key"]),
                    destination_shard=int(raw_waiter["destination_shard"]),
                )
                expected_request_id = build_claim_request_id(**locator)
                expected_auth = build_mock_claim_request_auth(
                    request_id=expected_request_id,
                    **locator,
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    "Atomic shard claim-request waiter fields are malformed."
                ) from exc
            claim_key = str(locator["claim_key"])
            proof_record = proof_records.get(claim_key)
            burn_receipt = burn_receipts.get(claim_key)
            expected_waiter_key = self.claim_request_waiter_key(
                request_id,
                claim_key,
            )
            if (
                str(waiter_key) != expected_waiter_key
                or request_id != expected_request_id
                or request_auth != expected_auth
                or int(locator["source_shard"]) != self.shard_id
                or int(locator["destination_shard"]) == self.shard_id
                or proof_record is None
                or burn_receipt is None
                or int(proof_record["source_block_height"])
                != int(locator["source_checkpoint_height"])
                or int(proof_record["source_tx_index"])
                != int(locator["source_tx_index"])
                or int(burn_receipt["output_index"])
                != int(locator["output_index"])
                or int(burn_receipt["dest_shard"])
                != int(locator["destination_shard"])
            ):
                raise ValueError(
                    "Atomic shard claim-request waiter violates source bindings."
                )
            loaded[expected_waiter_key] = {
                "request_id": request_id,
                "request_auth": request_auth,
                **locator,
            }
        return loaded

    def _validate_outbox_state(self, records: Any) -> dict[str, dict[str, Any]]:
        if not isinstance(records, dict):
            raise ValueError("Atomic shard durable outbox is malformed.")
        loaded: dict[str, dict[str, Any]] = {}
        for publication_id, record in records.items():
            encoded_id = str(publication_id)
            if (
                not is_sha256_hex(encoded_id)
                or not isinstance(record, dict)
                or str(record.get("publication_id", "")) != encoded_id
                or record.get("kind")
                not in {"source_certification", "shard_block", "eoc"}
                or int(record.get("source_shard", -1)) != self.shard_id
            ):
                raise ValueError("Atomic shard durable outbox record violates invariants.")
            if record["kind"] == "eoc":
                try:
                    epoch = int(record["epoch"])
                    cutoff_height = int(record["cutoff_height"])
                    tip_hash = str(record["tip_hash"])
                    eoc_hash = str(record["eoc_hash"])
                    eoc_qc = record["eoc_quorum_certificate"]
                except (KeyError, TypeError, ValueError) as exc:
                    raise ValueError("Durable EOC publication is malformed.") from exc
                expected_eoc_hash = build_eoc_hash(
                    epoch=epoch,
                    source_shard=self.shard_id,
                    cutoff_height=cutoff_height,
                    tip_hash=tip_hash,
                )
                if (
                    encoded_id != eoc_hash
                    or eoc_hash != expected_eoc_hash
                    or not validate_mock_eoc_quorum_certificate(
                        eoc_qc,
                        epoch=epoch,
                        source_shard=self.shard_id,
                        eoc_hash=eoc_hash,
                    )
                ):
                    raise ValueError("Durable EOC publication fails its mock QC.")
            elif record["kind"] in {"source_certification", "shard_block"}:
                candidate = record.get("candidate")
                try:
                    block_height = record["block_height"]
                    block_hash = record["block_hash"]
                except KeyError:
                    raise ValueError(
                        "Durable shard-block publication lacks block context."
                    ) from None
                if (
                    not isinstance(candidate, dict)
                    or type(block_height) is not int
                    or block_height <= 0
                    or not isinstance(block_hash, str)
                    or not is_sha256_hex(block_hash)
                    or candidate.get("source_shard") != self.shard_id
                    or candidate.get("block_hash") != block_hash
                    or encoded_id
                    != build_shard_publication_id(
                        self.shard_id,
                        block_height,
                        block_hash,
                    )
                ):
                    raise ValueError("Durable shard-block publication is malformed.")
                digest = record.get("digest")
                if record["kind"] == "source_certification" and digest is None:
                    raise ValueError("Source-certification task lacks a burn digest.")
                if digest is not None and (
                    not burn_digest_context_is_valid(
                        digest,
                        require_source_certificate=(record["kind"] == "shard_block"),
                    )
                    or digest.get("source_shard") != self.shard_id
                    or digest.get("block_height") != block_height
                    or digest.get("block_hash") != block_hash
                ):
                    raise ValueError("Durable shard-block digest is malformed.")
            loaded[encoded_id] = dict(record)
        return loaded

    def _load(self) -> None:
        assert self.storage_path is not None
        payload = json.loads(self.storage_path.read_text(encoding="utf-8"))
        if payload.get("schema_version") != self.SCHEMA_VERSION:
            raise ValueError("Unsupported atomic shard-state schema version.")
        if int(payload.get("shard_id", -1)) != self.shard_id:
            raise ValueError("Atomic shard-state shard identifier does not match.")
        destination = payload.get("destination")
        source = payload.get("source")
        block = payload.get("block")
        outbox = payload.get("outbox")
        certified_checkpoint_hash = str(payload.get("certified_checkpoint_hash", ""))
        epoch_control = payload.get("epoch_control")
        if (
            not isinstance(destination, dict)
            or not isinstance(source, dict)
            or not isinstance(block, dict)
            or not isinstance(epoch_control, dict)
        ):
            raise ValueError("Atomic shard-state document is malformed.")
        try:
            block_height = int(block["height"])
            block_hash = str(block["hash"])
            state_root = str(block["state_root"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Atomic shard-state block context is malformed.") from exc
        if (
            block_height < 0
            or not is_sha256_hex(block_hash)
            or not is_sha256_hex(state_root)
            or not is_sha256_hex(certified_checkpoint_hash)
        ):
            raise ValueError("Atomic shard-state block context violates invariants.")
        destination_balances, destination_receipts = self._validate_destination_state(
            destination.get("balances"),
            destination.get("consumed_receipts"),
        )
        source_accounts, source_receipts, source_proof_records = self._validate_source_state(
            source.get("accounts"),
            source.get("burn_receipts"),
            source.get("proof_records"),
        )
        claim_request_waiters = self._validate_claim_request_waiters(
            source.get("claim_request_waiters"),
            source_proof_records,
            source_receipts,
        )
        outbox_records = self._validate_outbox_state(outbox)
        self.destination_balances = destination_balances
        self.destination_receipts = destination_receipts
        self.source_accounts = source_accounts
        self.source_burn_receipts = source_receipts
        self.source_proof_records = source_proof_records
        self.claim_request_waiters = claim_request_waiters
        self.outbox_records = outbox_records
        self.block_height = block_height
        self.last_block_hash = block_hash
        self.state_root = state_root
        self.certified_checkpoint_hash = certified_checkpoint_hash
        try:
            current_epoch = int(epoch_control["current_epoch"])
            phase = str(epoch_control["phase"])
            freeze_cutoff_height = epoch_control["freeze_cutoff_height"]
            sealed = epoch_control["sealed"]
            eoc = epoch_control["eoc"]
            last_transition = epoch_control["last_transition"]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Atomic shard epoch-control state is malformed.") from exc
        if (
            current_epoch <= 0
            or phase not in {"ACTIVE", "FREEZING", "SEALED"}
            or type(sealed) is not bool
            or (
                phase == "ACTIVE"
                and (sealed or eoc is not None or freeze_cutoff_height is not None)
            )
            or (
                phase == "FREEZING"
                and (
                    sealed
                    or eoc is not None
                    or type(freeze_cutoff_height) is not int
                    or freeze_cutoff_height < 0
                )
            )
            or (
                phase == "SEALED"
                and (
                    not sealed
                    or not isinstance(eoc, dict)
                    or type(freeze_cutoff_height) is not int
                    or freeze_cutoff_height < 0
                    or eoc.get("cutoff_height") != freeze_cutoff_height
                    or not eoc_record_is_valid(
                        eoc,
                        expected_epoch=current_epoch,
                        expected_source_shard=self.shard_id,
                    )
                    or eoc.get("tip_hash") != certified_checkpoint_hash
                )
            )
            or (last_transition is not None and not isinstance(last_transition, dict))
        ):
            raise ValueError("Atomic shard epoch-control state violates invariants.")
        eoc_outbox = [
            record
            for record in outbox_records.values()
            if record.get("kind") == "eoc"
        ]
        if (
            phase == "SEALED"
            and (
                len(eoc_outbox) != 1
                or eoc_outbox[0].get("eoc_hash") != eoc.get("eoc_hash")
            )
        ) or (phase != "SEALED" and eoc_outbox):
            raise ValueError("Atomic shard EOC phase/outbox state is inconsistent.")
        self.epoch_control = {
            "current_epoch": current_epoch,
            "phase": phase,
            "freeze_cutoff_height": freeze_cutoff_height,
            "sealed": sealed,
            "eoc": eoc,
            "last_transition": last_transition,
        }

    def _persist_candidate(
        self,
        destination_balances: dict[str, int],
        destination_receipts: dict[str, dict[str, Any]],
        source_accounts: dict[str, dict[str, int]],
        source_burn_receipts: dict[ClaimKey, dict[str, Any]],
        source_proof_records: dict[ClaimKey, dict[str, Any]],
        claim_request_waiters: dict[str, dict[str, Any]],
        outbox_records: dict[str, dict[str, Any]],
        certified_checkpoint_hash: str,
        block_height: int,
        block_hash: str,
        state_root: str,
        epoch_control: dict[str, Any] | None = None,
    ) -> None:
        if self.storage_path is None:
            return
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = self.storage_path.with_name(
            f"{self.storage_path.name}.tmp-{os.getpid()}-{threading.get_ident()}"
        )
        payload = {
            "schema_version": self.SCHEMA_VERSION,
            "shard_id": self.shard_id,
            "certified_checkpoint_hash": certified_checkpoint_hash,
            "epoch_control": (
                self.epoch_control if epoch_control is None else epoch_control
            ),
            "block": {
                "height": block_height,
                "hash": block_hash,
                "state_root": state_root,
            },
            "destination": {
                "balances": destination_balances,
                "consumed_receipts": destination_receipts,
            },
            "source": {
                "accounts": source_accounts,
                "burn_receipts": source_burn_receipts,
                "proof_records": source_proof_records,
                "claim_request_waiters": claim_request_waiters,
            },
            "outbox": outbox_records,
        }
        fsync_wall_sec = 0.0
        serialized_bytes = 0
        try:
            with temporary_path.open("w", encoding="utf-8", newline="\n") as handle:
                json.dump(payload, handle, sort_keys=True, separators=(",", ":"))
                handle.flush()
                fsync_started = time.monotonic()
                os.fsync(handle.fileno())
                fsync_wall_sec = time.monotonic() - fsync_started
            serialized_bytes = temporary_path.stat().st_size
            os.replace(temporary_path, self.storage_path)
            self.persistence_call_count += 1
            self.persistence_bytes_written += serialized_bytes
            self.persistence_fsync_wall_sec += fsync_wall_sec
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def commit_candidate(
        self,
        *,
        destination_balances: dict[str, int],
        destination_receipts: dict[str, dict[str, Any]],
        source_accounts: dict[str, dict[str, int]],
        source_burn_receipts: dict[ClaimKey, dict[str, Any]],
        source_proof_records: dict[ClaimKey, dict[str, Any]],
        outbox_records: dict[str, dict[str, Any]],
        certified_checkpoint_hash: str | None = None,
        block_height: int,
        block_hash: str,
        state_root: str,
    ) -> None:
        """Persist and then expose one complete shard-block state candidate."""
        if (
            block_height <= self.block_height
            or not is_sha256_hex(block_hash)
            or not is_sha256_hex(state_root)
        ):
            raise ValueError("Atomic shard-state candidate block context is invalid.")
        with self.lock:
            candidate_checkpoint_hash = (
                certified_checkpoint_hash
                if certified_checkpoint_hash is not None
                else self.certified_checkpoint_hash
            )
            if not is_sha256_hex(candidate_checkpoint_hash):
                raise ValueError("Atomic shard checkpoint hash is malformed.")
            self._persist_candidate(
                destination_balances,
                destination_receipts,
                source_accounts,
                source_burn_receipts,
                source_proof_records,
                self.claim_request_waiters,
                outbox_records,
                candidate_checkpoint_hash,
                block_height,
                block_hash,
                state_root,
            )
            self.destination_balances = destination_balances
            self.destination_receipts = destination_receipts
            self.source_accounts = source_accounts
            self.source_burn_receipts = source_burn_receipts
            self.source_proof_records = source_proof_records
            self.outbox_records = outbox_records
            self.block_height = block_height
            self.last_block_hash = block_hash
            self.state_root = state_root
            self.certified_checkpoint_hash = candidate_checkpoint_hash

    def commit_source_proof_records(
        self,
        proof_records: dict[ClaimKey, dict[str, Any]],
        outbox_records: dict[str, dict[str, Any]],
        certified_checkpoint_hash: str | None = None,
        claim_request_waiters: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        """Durably update retained proof metadata without changing ledger state."""
        if (
            self.block_height <= 0
            or self.last_block_hash is None
            or not is_sha256_hex(self.state_root)
        ):
            raise ValueError("Cannot persist proof metadata before a source block commit.")
        with self.lock:
            candidate_certified_checkpoint_hash = (
                certified_checkpoint_hash
                if certified_checkpoint_hash is not None
                else self.certified_checkpoint_hash
            )
            if not is_sha256_hex(candidate_certified_checkpoint_hash):
                raise ValueError("Certified checkpoint hash is malformed.")
            self._persist_candidate(
                self.destination_balances,
                self.destination_receipts,
                self.source_accounts,
                self.source_burn_receipts,
                proof_records,
                (
                    self.claim_request_waiters
                    if claim_request_waiters is None
                    else claim_request_waiters
                ),
                outbox_records,
                candidate_certified_checkpoint_hash,
                self.block_height,
                self.last_block_hash,
                self.state_root,
            )
            self.source_proof_records = proof_records
            if claim_request_waiters is not None:
                self.claim_request_waiters = claim_request_waiters
            self.outbox_records = outbox_records
            self.certified_checkpoint_hash = candidate_certified_checkpoint_hash

    def record_claim_request_waiters(
        self,
        requests: list[dict[str, Any]],
    ) -> bool:
        """Durably retain an authenticated pull batch until receipts arrive.

        A request may arrive while the source output is tentative or merely
        source-certified.  Retaining it in the same atomic shard document avoids
        relying on repeated network polling to bridge lower-chain finality.
        """
        if not requests or len(requests) > PROOF_RECEIPT_BATCH_LIMIT:
            return False
        try:
            candidate_waiters = {
                key: dict(value)
                for key, value in self.claim_request_waiters.items()
            }
            for request in requests:
                request_id = str(request["request_id"])
                claim_key = str(request["claim_key"])
                waiter_key = self.claim_request_waiter_key(request_id, claim_key)
                candidate_waiters[waiter_key] = {
                    "request_id": request_id,
                    "request_auth": str(request["request_auth"]),
                    "source_shard": int(request["source_shard"]),
                    "source_checkpoint_height": int(
                        request["source_checkpoint_height"]
                    ),
                    "source_tx_index": int(request["source_tx_index"]),
                    "output_index": int(request["output_index"]),
                    "claim_key": claim_key,
                    "destination_shard": int(request["destination_shard"]),
                }
            validated = self._validate_claim_request_waiters(
                candidate_waiters,
                self.source_proof_records,
                self.source_burn_receipts,
            )
        except (KeyError, TypeError, ValueError):
            return False

        if validated == self.claim_request_waiters:
            return True
        self.commit_source_proof_records(
            {key: dict(value) for key, value in self.source_proof_records.items()},
            {key: dict(value) for key, value in self.outbox_records.items()},
            claim_request_waiters=validated,
        )
        return True

    def record_claim_request_waiter(self, request: dict[str, Any]) -> bool:
        """Backward-compatible one-item wrapper around waiter batching."""
        return self.record_claim_request_waiters([request])

    def finalized_claim_request_waiters(
        self,
        claim_keys: set[ClaimKey] | None = None,
    ) -> list[dict[str, Any]]:
        """Return durable requests whose proof bundle is already pull-servable."""
        ready: list[dict[str, Any]] = []
        for waiter in self.claim_request_waiters.values():
            claim_key = str(waiter["claim_key"])
            if claim_keys is not None and claim_key not in claim_keys:
                continue
            proof_record = self.source_proof_records.get(claim_key)
            if (
                proof_record is not None
                and proof_record.get("proof_status")
                in {OUTPUT_LOWER_FINALIZED, OUTPUT_CLAIMED}
                and isinstance(proof_record.get("transaction"), dict)
                and isinstance(proof_record.get("claim_proof"), dict)
            ):
                ready.append(dict(waiter))
        return sorted(
            ready,
            key=lambda waiter: (str(waiter["request_id"]), str(waiter["claim_key"])),
        )

    def certify_source_publication(self, publication_id: str) -> dict[str, Any]:
        """Durably turn a tentative burn block into a lower-publication task."""
        record = self.outbox_records.get(publication_id)
        if record is None:
            raise ValueError("Source-certification task is not durable.")
        if record.get("kind") == "shard_block":
            return record
        digest = record.get("digest")
        if (
            record.get("kind") != "source_certification"
            or not burn_digest_context_is_valid(
                digest,
                require_source_certificate=False,
            )
            or digest.get("source_certificate") is not None
            or digest.get("previous_certified_checkpoint_hash")
            != self.certified_checkpoint_hash
        ):
            raise ValueError("Source-certification task violates checkpoint invariants.")

        source_certificate = build_mock_source_certificate(
            epoch=int(digest["epoch"]),
            source_shard=self.shard_id,
            certified_checkpoint_hash=str(digest["certified_checkpoint_hash"]),
            burn_output_root=str(digest["burn_output_root"]),
        )
        certified_digest = dict(digest)
        certified_digest["source_certificate"] = source_certificate
        candidate_proof_records = {
            key: dict(value) for key, value in self.source_proof_records.items()
        }
        claim_keys: list[str] = []
        for tx_payload in certified_digest["burn_txs"]:
            claim_key = transaction_from_payload(tx_payload).burn_output().claim_key
            proof_record = candidate_proof_records.get(claim_key)
            if (
                proof_record is None
                or proof_record.get("proof_status") != OUTPUT_TENTATIVE
                or proof_record.get("certified_checkpoint_hash")
                != certified_digest["certified_checkpoint_hash"]
            ):
                raise ValueError("Tentative output does not match certification task.")
            candidate_proof_records[claim_key] = {
                **proof_record,
                "proof_status": OUTPUT_SOURCE_CERTIFIED,
                "source_certificate": source_certificate,
            }
            claim_keys.append(claim_key)
        if not claim_keys:
            raise ValueError("Source-certification task contains no burn outputs.")

        certified_record = {
            **record,
            "kind": "shard_block",
            "digest": certified_digest,
        }
        candidate_outbox = {
            key: dict(value) for key, value in self.outbox_records.items()
        }
        candidate_outbox[publication_id] = certified_record
        self.commit_source_proof_records(
            candidate_proof_records,
            candidate_outbox,
            certified_checkpoint_hash=str(
                certified_digest["certified_checkpoint_hash"]
            ),
        )
        return certified_record

    def commit_epoch_control(
        self,
        epoch_control: dict[str, Any],
        outbox_records: dict[str, dict[str, Any]],
    ) -> None:
        """Persist epoch control and its recovery task in the shard document."""
        if self.block_height < 0 or self.last_block_hash is None:
            raise ValueError("Epoch control requires a valid durable shard context.")
        with self.lock:
            self._persist_candidate(
                self.destination_balances,
                self.destination_receipts,
                self.source_accounts,
                self.source_burn_receipts,
                self.source_proof_records,
                self.claim_request_waiters,
                outbox_records,
                self.certified_checkpoint_hash,
                self.block_height,
                self.last_block_hash,
                self.state_root,
                epoch_control,
            )
            self.epoch_control = epoch_control
            self.outbox_records = outbox_records

    def acknowledge_candidate_publication(self, publication_id: str) -> None:
        """Transport ack may clear only a block that has no source record."""
        record = self.outbox_records.get(publication_id)
        if (
            record is None
            or record.get("kind") != "shard_block"
            or record.get("digest") is not None
        ):
            return
        self.remove_outbox_record(publication_id)

    def remove_outbox_record(self, publication_id: str) -> None:
        """Atomically acknowledge one idempotent publication."""
        if publication_id not in self.outbox_records:
            return
        candidate_outbox = {
            key: dict(value)
            for key, value in self.outbox_records.items()
            if key != publication_id
        }
        self.commit_source_proof_records(
            {key: dict(value) for key, value in self.source_proof_records.items()},
            candidate_outbox,
        )

    def record_destination_receipts(
        self,
        receipts: list[dict[str, Any]],
    ) -> bool:
        """Validate a receipt batch, then expose it with one atomic replace.

        The candidate is built completely before persistence.  A malformed item
        therefore rejects the whole batch, while a crash before or after
        ``os.replace`` exposes respectively the old or complete new document.
        """
        if not receipts or len(receipts) > PROOF_RECEIPT_BATCH_LIMIT:
            return False
        candidate_proof_records = {
            key: dict(value) for key, value in self.source_proof_records.items()
        }
        candidate_waiters = {
            key: dict(value) for key, value in self.claim_request_waiters.items()
        }
        changed = False

        for receipt in receipts:
            try:
                request_id = str(receipt["request_id"])
                claim_key = str(receipt["claim_key"])
                destination_shard = int(receipt["destination_shard"])
                destination_block_height = int(receipt["destination_block_height"])
                destination_block_hash = str(receipt["destination_block_hash"])
                receipt_commitment = str(receipt["receipt_commitment"])
                proof_record = candidate_proof_records[claim_key]
                burn_receipt = self.source_burn_receipts[claim_key]
                expected_request_id = build_claim_request_id(
                    source_shard=self.shard_id,
                    source_checkpoint_height=int(proof_record["source_block_height"]),
                    source_tx_index=int(proof_record["source_tx_index"]),
                    output_index=int(burn_receipt["output_index"]),
                    claim_key=claim_key,
                    destination_shard=destination_shard,
                )
                expected_receipt = build_destination_receipt_commitment(
                    request_id=request_id,
                    claim_key=claim_key,
                    destination_shard=destination_shard,
                    destination_block_height=destination_block_height,
                    destination_block_hash=destination_block_hash,
                )
            except (KeyError, TypeError, ValueError):
                return False
            if (
                proof_record.get("proof_status")
                not in {OUTPUT_LOWER_FINALIZED, OUTPUT_CLAIMED}
                or request_id != expected_request_id
                or int(proof_record.get("destination_shard", -1))
                != destination_shard
                or not is_sha256_hex(destination_block_hash)
                or receipt_commitment != expected_receipt
            ):
                return False

            waiter_key = self.claim_request_waiter_key(request_id, claim_key)
            if waiter_key in candidate_waiters:
                del candidate_waiters[waiter_key]
                changed = True
            if proof_record.get("proof_status") != OUTPUT_CLAIMED:
                candidate_proof_records[claim_key] = {
                    **proof_record,
                    "proof_status": OUTPUT_CLAIMED,
                    "destination_receipt_verified": True,
                    "destination_shard": destination_shard,
                    "destination_block_height": destination_block_height,
                    "destination_block_hash": destination_block_hash,
                    "destination_receipt_commitment": receipt_commitment,
                }
                changed = True

        if changed:
            self.commit_source_proof_records(
                candidate_proof_records,
                {key: dict(value) for key, value in self.outbox_records.items()},
                claim_request_waiters=candidate_waiters,
            )
        return True

    def record_destination_receipt(
        self,
        *,
        request_id: str,
        claim_key: ClaimKey,
        destination_shard: int,
        destination_block_height: int,
        destination_block_hash: str,
        receipt_commitment: str,
    ) -> bool:
        """Backward-compatible one-item wrapper around atomic batch receipt."""
        return self.record_destination_receipts(
            [
                {
                    "request_id": request_id,
                    "claim_key": claim_key,
                    "destination_shard": destination_shard,
                    "destination_block_height": destination_block_height,
                    "destination_block_hash": destination_block_hash,
                    "receipt_commitment": receipt_commitment,
                }
            ]
        )


@dataclass
class PrototypeStats:
    generated_total: int = 0
    generated_measured: int = 0
    generated_cross_shard_measured: int = 0
    generated_intra_shard_measured: int = 0
    completed_total_during_measurement: int = 0
    completed_cross_shard_during_measurement: int = 0
    completed_intra_shard_during_measurement: int = 0
    completed_total_measured: int = 0
    completed_cross_shard: int = 0
    completed_intra_shard: int = 0
    intershard_messages_total: int = 0
    candidate_announcements_total: int = 0
    digest_submissions_total: int = 0
    submitted_burn_txs_total: int = 0
    ordered_digests_total: int = 0
    ordered_burn_txs_total: int = 0
    duplicate_claim_rejections: int = 0
    proof_validation_failures: int = 0
    source_burn_validation_failures: int = 0
    lower_chain_rounds: int = 0
    lower_chain_idle_rounds: int = 0
    ordering_queue_max_length: int = 0
    ordering_queue_end_length: int = 0
    ordering_queue_samples: list[int] = field(default_factory=list)
    candidate_pool_sizes: list[int] = field(default_factory=list)
    cross_shard_latencies: list[float] = field(default_factory=list)
    sharder_src_inclusion: list[float] = field(default_factory=list)
    sharder_ordering_waits: list[float] = field(default_factory=list)
    sharder_proof_times: list[float] = field(default_factory=list)
    sharder_dst_inclusion: list[float] = field(default_factory=list)
    shard_mempool_samples: list[int] = field(default_factory=list)
    shard_claim_queue_samples: list[int] = field(default_factory=list)
    block_batch_sizes: list[int] = field(default_factory=list)
    baseline_lock_waits: list[float] = field(default_factory=list)
    baseline_coordination_latencies: list[float] = field(default_factory=list)


class MetricsCollector:
    def __init__(self, case: RunCase):
        self.case = case
        self.scale = case.time_scale
        self.lock = threading.Lock()
        self.stats = PrototypeStats()

    def to_sim(self, wall_delta: float) -> float:
        return wall_delta / self.scale

    def completion_is_during_measurement(
        self, tx: TransactionRecord, completed_wall: float
    ) -> bool:
        completed_sim = tx.created_sim + self.to_sim(completed_wall - tx.created_wall)
        return (
            self.case.warmup_sec
            <= completed_sim
            < self.case.warmup_sec + self.case.measure_sec
        )

    def completion_is_by_drain_end(
        self, tx: TransactionRecord, completed_wall: float
    ) -> bool:
        completed_sim = tx.created_sim + self.to_sim(completed_wall - tx.created_wall)
        return completed_sim < (
            self.case.warmup_sec + self.case.measure_sec + self.case.drain_sec
        )

    def mark_generated(self, tx: TransactionRecord) -> None:
        with self.lock:
            self.stats.generated_total += 1
            if not tx.measure:
                return
            self.stats.generated_measured += 1
            if tx.cross_shard:
                self.stats.generated_cross_shard_measured += 1
            else:
                self.stats.generated_intra_shard_measured += 1

    def mark_intra_completed(self, tx: TransactionRecord, completed_wall: float) -> None:
        with self.lock:
            if self.completion_is_during_measurement(tx, completed_wall):
                self.stats.completed_total_during_measurement += 1
                self.stats.completed_intra_shard_during_measurement += 1
            if not tx.measure or not self.completion_is_by_drain_end(
                tx, completed_wall
            ):
                return
            self.stats.completed_total_measured += 1
            self.stats.completed_intra_shard += 1

    def mark_cross_completed(self, tx: TransactionRecord, completed_wall: float) -> None:
        with self.lock:
            if self.completion_is_during_measurement(tx, completed_wall):
                self.stats.completed_total_during_measurement += 1
                self.stats.completed_cross_shard_during_measurement += 1
            if not tx.measure or not self.completion_is_by_drain_end(
                tx, completed_wall
            ):
                return
            self.stats.completed_total_measured += 1
            self.stats.completed_cross_shard += 1
            self.stats.cross_shard_latencies.append(self.to_sim(completed_wall - tx.created_wall))

            if tx.burn_included_wall is not None:
                self.stats.sharder_src_inclusion.append(
                    self.to_sim(tx.burn_included_wall - tx.created_wall)
                )
            if tx.ordered_wall is not None and tx.burn_included_wall is not None:
                self.stats.sharder_ordering_waits.append(
                    self.to_sim(tx.ordered_wall - tx.burn_included_wall)
                )
            if tx.proof_verified_wall is not None and tx.ordered_wall is not None:
                self.stats.sharder_proof_times.append(
                    self.to_sim(tx.proof_verified_wall - tx.ordered_wall)
                )
            if tx.claim_included_wall is not None and tx.proof_verified_wall is not None:
                self.stats.sharder_dst_inclusion.append(
                    self.to_sim(tx.claim_included_wall - tx.proof_verified_wall)
                )

    def mark_2pc_cross_completed(self, tx: TransactionRecord, completed_wall: float) -> None:
        with self.lock:
            if self.completion_is_during_measurement(tx, completed_wall):
                self.stats.completed_total_during_measurement += 1
                self.stats.completed_cross_shard_during_measurement += 1
            if not tx.measure or not self.completion_is_by_drain_end(
                tx, completed_wall
            ):
                return
            self.stats.completed_total_measured += 1
            self.stats.completed_cross_shard += 1
            self.stats.cross_shard_latencies.append(self.to_sim(completed_wall - tx.created_wall))
            if tx.lock_acquired_wall is not None and tx.burn_included_wall is not None:
                self.stats.baseline_lock_waits.append(
                    self.to_sim(tx.lock_acquired_wall - tx.burn_included_wall)
                )
            if tx.burn_included_wall is not None:
                self.stats.baseline_coordination_latencies.append(
                    self.to_sim(completed_wall - tx.burn_included_wall)
                )

    def record_2pc_messages(self) -> None:
        with self.lock:
            self.stats.intershard_messages_total += 4

    def record_proof_message_pair(self) -> None:
        with self.lock:
            self.stats.intershard_messages_total += 2

    def record_candidate_announcement(self) -> None:
        with self.lock:
            self.stats.candidate_announcements_total += 1

    def record_digest_submission(self, burn_count: int) -> None:
        with self.lock:
            self.stats.digest_submissions_total += 1
            self.stats.submitted_burn_txs_total += burn_count

    def record_ordered_digest(self, burn_count: int) -> None:
        with self.lock:
            self.stats.ordered_digests_total += 1
            self.stats.ordered_burn_txs_total += burn_count

    def record_duplicate_claim(self) -> None:
        with self.lock:
            self.stats.duplicate_claim_rejections += 1

    def record_proof_validation_failure(self) -> None:
        with self.lock:
            self.stats.proof_validation_failures += 1

    def record_source_burn_validation_failures(self, count: int) -> None:
        with self.lock:
            self.stats.source_burn_validation_failures += count

    def record_lower_chain_round(
        self,
        candidate_pool_size: int,
        queue_len_before: int,
        had_candidate: bool,
    ) -> None:
        with self.lock:
            self.stats.lower_chain_rounds += 1
            if not had_candidate:
                self.stats.lower_chain_idle_rounds += 1
            self.stats.candidate_pool_sizes.append(candidate_pool_size)
            self.stats.ordering_queue_samples.append(queue_len_before)
            self.stats.ordering_queue_max_length = max(
                self.stats.ordering_queue_max_length, queue_len_before
            )

    def record_ordering_queue_end(self, queue_length: int) -> None:
        with self.lock:
            self.stats.ordering_queue_end_length = queue_length

    def record_shard_queue_sample(self, mempool_len: int, claim_queue_len: int) -> None:
        with self.lock:
            self.stats.shard_mempool_samples.append(mempool_len)
            self.stats.shard_claim_queue_samples.append(claim_queue_len)

    def record_block_batch_size(self, batch_size: int) -> None:
        with self.lock:
            self.stats.block_batch_sizes.append(batch_size)

    def summarize(self, runtime_wall_sec: float) -> dict[str, Any]:
        stats = self.stats

        def safe_mean(values: list[float]) -> float:
            return float(np.mean(values)) if values else math.nan

        def safe_median(values: list[float]) -> float:
            return float(np.median(values)) if values else math.nan

        def safe_p95(values: list[float]) -> float:
            return float(np.percentile(values, 95)) if values else math.nan

        ordering_messages_total = stats.candidate_announcements_total + stats.digest_submissions_total
        messages_per_cross = (
            stats.intershard_messages_total / stats.completed_cross_shard
            if stats.completed_cross_shard > 0
            else math.nan
        )
        total_completion_ratio_by_drain_end = (
            stats.completed_total_measured / stats.generated_measured
            if stats.generated_measured > 0
            else math.nan
        )
        cross_shard_completion_ratio_by_drain_end = (
            stats.completed_cross_shard / stats.generated_cross_shard_measured
            if stats.generated_cross_shard_measured > 0
            else math.nan
        )
        observation_sim_sec = self.case.warmup_sec + self.case.measure_sec + self.case.drain_sec
        capacity_per_round = max(1, self.case.B_l // self.case.h)
        available_digest_slots = stats.lower_chain_rounds * capacity_per_round
        ordering_scheduled_duration_sec = stats.lower_chain_rounds * self.case.T_l
        ordering_offered_load_rate = (
            stats.digest_submissions_total / observation_sim_sec
            if observation_sim_sec > 0.0
            else math.nan
        )
        ordering_nominal_capacity_rate = (
            capacity_per_round / self.case.T_l
            if self.case.T_l > 0.0
            else math.nan
        )
        ordering_offered_load_factor = (
            ordering_offered_load_rate / ordering_nominal_capacity_rate
            if ordering_nominal_capacity_rate > 0.0
            else math.nan
        )
        ordering_output_rate = (
            stats.ordered_digests_total / observation_sim_sec
            if observation_sim_sec > 0.0
            else math.nan
        )
        ordering_realized_scheduled_capacity_rate = (
            available_digest_slots / observation_sim_sec
            if observation_sim_sec > 0.0
            else math.nan
        )
        ordering_realized_service_fraction = (
            stats.ordered_digests_total / available_digest_slots
            if available_digest_slots > 0
            else math.nan
        )
        ordering_utilization = ordering_realized_service_fraction
        burns_per_input_digest = (
            stats.submitted_burn_txs_total / stats.digest_submissions_total
            if stats.digest_submissions_total > 0
            else math.nan
        )
        burns_per_output_digest = (
            stats.ordered_burn_txs_total / stats.ordered_digests_total
            if stats.ordered_digests_total > 0
            else math.nan
        )

        return {
            "experiment_suite": self.case.experiment_suite,
            "system": self.case.system,
            "seed": self.case.seed,
            "N": self.case.N,
            "lambda_tx_per_sec": self.case.lambda_tx_per_sec,
            "rho": self.case.rho,
            "w": self.case.w,
            "T_u_sec": self.case.T_u,
            "T_l_sec": self.case.T_l,
            "mu_n_sec": self.case.mu_n,
            "sigma_n_sec": self.case.sigma_n,
            "proof_verify_sec": self.case.proof_verify_sec,
            "B_l_bytes": self.case.B_l,
            "h_bytes": self.case.h,
            "capacity_digests_per_lower_block": max(1, self.case.B_l // self.case.h),
            "ordering_unit_kind": "physical_source_block_digest",
            "block_tx_capacity": self.case.block_tx_capacity,
            "miner_pool_per_shard": self.case.miner_pool_per_shard,
            "driver_tick_sec": self.case.driver_tick_sec,
            "warmup_sec": self.case.warmup_sec,
            "measure_sec": self.case.measure_sec,
            "drain_sec": self.case.drain_sec,
            "time_scale": self.case.time_scale,
            "generated_total": stats.generated_total,
            "generated_measured": stats.generated_measured,
            "generated_cross_shard_measured": stats.generated_cross_shard_measured,
            "generated_intra_shard_measured": stats.generated_intra_shard_measured,
            "completed_total_during_measurement": (
                stats.completed_total_during_measurement
            ),
            "completed_cross_shard_during_measurement": (
                stats.completed_cross_shard_during_measurement
            ),
            "completed_intra_shard_during_measurement": (
                stats.completed_intra_shard_during_measurement
            ),
            "completed_total_measured": stats.completed_total_measured,
            "completed_cross_shard": stats.completed_cross_shard,
            "completed_intra_shard": stats.completed_intra_shard,
            "incomplete_measured": stats.generated_measured - stats.completed_total_measured,
            "incomplete_cross_shard_measured": stats.generated_cross_shard_measured
            - stats.completed_cross_shard,
            "total_completion_ratio_by_drain_end": (
                total_completion_ratio_by_drain_end
            ),
            "cross_shard_completion_ratio_by_drain_end": (
                cross_shard_completion_ratio_by_drain_end
            ),
            "total_completion_ratio": total_completion_ratio_by_drain_end,
            "cross_shard_completion_ratio": (
                cross_shard_completion_ratio_by_drain_end
            ),
            "measurement_window_completion_throughput_tps": (
                stats.completed_total_during_measurement / self.case.measure_sec
            ),
            "measurement_window_cross_shard_completion_throughput_tps": (
                stats.completed_cross_shard_during_measurement
                / self.case.measure_sec
            ),
            "measurement_window_intra_shard_completion_throughput_tps": (
                stats.completed_intra_shard_during_measurement
                / self.case.measure_sec
            ),
            # Backward-compatible aliases.  See the metadata for their legacy
            # cohort/window semantics.
            "completed_total_ratio": total_completion_ratio_by_drain_end,
            "completed_cross_shard_ratio": (
                cross_shard_completion_ratio_by_drain_end
            ),
            "throughput_tps": stats.completed_total_measured / self.case.measure_sec,
            "cross_shard_latency_mean_sec": safe_mean(stats.cross_shard_latencies),
            "cross_shard_latency_median_sec": safe_median(stats.cross_shard_latencies),
            "cross_shard_latency_p95_sec": safe_p95(stats.cross_shard_latencies),
            "cross_shard_latency_conditional_on_completion_mean_sec": safe_mean(
                stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_median_sec": safe_median(
                stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_p95_sec": safe_p95(
                stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_sample_count": len(
                stats.cross_shard_latencies
            ),
            "intershard_messages_total": stats.intershard_messages_total,
            "intershard_messages_per_completed_cross_shard": messages_per_cross,
            "ordering_messages_total": ordering_messages_total,
            "candidate_announcements_total": stats.candidate_announcements_total,
            "digest_submissions_total": stats.digest_submissions_total,
            "submitted_burn_txs_total": stats.submitted_burn_txs_total,
            "sharder_src_inclusion_mean_sec": safe_mean(stats.sharder_src_inclusion),
            "sharder_ordering_wait_mean_sec": safe_mean(stats.sharder_ordering_waits),
            "sharder_proof_time_mean_sec": safe_mean(stats.sharder_proof_times),
            "sharder_dst_inclusion_mean_sec": safe_mean(stats.sharder_dst_inclusion),
            "duplicate_claim_rejections": stats.duplicate_claim_rejections,
            "proof_validation_failures": stats.proof_validation_failures,
            "source_burn_validation_failures": stats.source_burn_validation_failures,
            "ordered_digests_total": stats.ordered_digests_total,
            "ordered_burn_txs_total": stats.ordered_burn_txs_total,
            "lower_chain_physical_digest_input_rate_per_sim_sec": (
                stats.digest_submissions_total / observation_sim_sec
            ),
            "lower_chain_physical_digest_output_rate_per_sim_sec": (
                stats.ordered_digests_total / observation_sim_sec
            ),
            "ordering_physical_digest_capacity_rate_per_sim_sec": (
                capacity_per_round / self.case.T_l
            ),
            "ordering_offered_load_rate": ordering_offered_load_rate,
            "ordering_offered_load_factor": ordering_offered_load_factor,
            "ordering_output_rate": ordering_output_rate,
            "ordering_capacity_per_round": capacity_per_round,
            "ordering_nominal_capacity_rate": ordering_nominal_capacity_rate,
            "ordering_realized_scheduled_capacity_rate": (
                ordering_realized_scheduled_capacity_rate
            ),
            "ordering_realized_service_fraction": (
                ordering_realized_service_fraction
            ),
            "ordering_observation_duration_sec": observation_sim_sec,
            "ordering_scheduled_duration_sec": ordering_scheduled_duration_sec,
            "ordering_actual_rounds": stats.lower_chain_rounds,
            "ordering_utilization": ordering_utilization,
            "lower_chain_burns_per_input_physical_digest": burns_per_input_digest,
            "lower_chain_burns_per_output_physical_digest": burns_per_output_digest,
            "lower_chain_rounds": stats.lower_chain_rounds,
            "lower_chain_idle_rounds": stats.lower_chain_idle_rounds,
            "lower_chain_idle_ratio": (
                stats.lower_chain_idle_rounds / stats.lower_chain_rounds
                if stats.lower_chain_rounds > 0
                else math.nan
            ),
            "mean_candidate_pool_size": safe_mean(stats.candidate_pool_sizes),
            "ordering_mean_queue_length": safe_mean(stats.ordering_queue_samples),
            "ordering_queue_p95_length": safe_p95(stats.ordering_queue_samples),
            "ordering_max_queue_length": stats.ordering_queue_max_length,
            "ordering_queue_end_length": stats.ordering_queue_end_length,
            "shard_mempool_mean": safe_mean(stats.shard_mempool_samples),
            "shard_claim_queue_mean": safe_mean(stats.shard_claim_queue_samples),
            "block_batch_size_mean": safe_mean(stats.block_batch_sizes),
            "baseline_lock_wait_mean_sec": safe_mean(stats.baseline_lock_waits),
            "baseline_coordination_latency_mean_sec": safe_mean(stats.baseline_coordination_latencies),
            "runtime_wall_sec": runtime_wall_sec,
        }


class ManagedThread(threading.Thread):
    def __init__(self, name: str):
        super().__init__(name=name, daemon=True)
        self.failure: str | None = None
        self._stop_requested = threading.Event()
        self.terminated = threading.Event()

    def request_stop(self) -> None:
        """Ask the worker to stop after its current synchronous operation."""
        self._stop_requested.set()

    def stop_requested(self) -> bool:
        return self._stop_requested.is_set()

    def run(self) -> None:
        try:
            self.run_impl()
        except Exception:
            self.failure = traceback.format_exc()
        finally:
            self.terminated.set()

    def run_impl(self) -> None:
        raise NotImplementedError


class TxGeneratorThread(ManagedThread):
    def __init__(
        self,
        case: RunCase,
        shard_inboxes: dict[int, queue.Queue],
        metrics: MetricsCollector,
        start_wall: float,
    ):
        super().__init__(name="tx-generator")
        self.case = case
        self.shard_inboxes = shard_inboxes
        self.metrics = metrics
        self.start_wall = start_wall
        self.route_rng = random.Random(case.seed + 101)
        self.poisson_rng = np.random.default_rng(case.seed + 202)
        self.next_tx_id = 0
        self.next_sender_nonce: dict[tuple[int, str], int] = {}

    def now_sim(self) -> float:
        return (time.monotonic() - self.start_wall) / self.case.time_scale

    def route_transaction(self) -> tuple[int, int, bool]:
        source = self.route_rng.randrange(self.case.N)
        cross = self.route_rng.random() < self.case.rho
        if not cross:
            return source, source, False
        dest = self.route_rng.randrange(self.case.N - 1)
        if dest >= source:
            dest += 1
        return source, dest, True

    def run_impl(self) -> None:
        tick_real = self.case.driver_tick_sec * self.case.time_scale
        warmup_end = self.case.warmup_sec
        measure_end = self.case.warmup_sec + self.case.measure_sec
        tick_count_float = measure_end / self.case.driver_tick_sec
        tick_count = int(round(tick_count_float))
        if not math.isclose(
            tick_count_float,
            float(tick_count),
            rel_tol=0.0,
            abs_tol=1e-9,
        ):
            raise ValueError(
                "warmup_sec + measure_sec must contain an integer number of "
                "driver ticks"
            )

        # The declared tick schedule, not thread wake-up time, is the workload
        # clock.  A delayed generator catches up every elapsed tick instead of
        # dropping arrivals at a wall-clock boundary.  This also makes cohort
        # membership and paired traces independent of system execution cost.
        for tick_index in range(tick_count):
            scheduled_sim_time = tick_index * self.case.driver_tick_sec
            scheduled_wall = self.start_wall + tick_index * tick_real
            remaining = scheduled_wall - time.monotonic()
            if remaining > 0.0 and self._stop_requested.wait(remaining):
                return
            if self.stop_requested():
                return

            expected_count = self.case.lambda_tx_per_sec * self.case.driver_tick_sec
            batch_count = int(self.poisson_rng.poisson(expected_count))
            for _ in range(batch_count):
                if self.stop_requested():
                    return
                source, dest, cross = self.route_transaction()
                sender = (
                    f"shard-{source}-cross-sender-"
                    f"{self.next_tx_id % WORKLOAD_SENDERS_PER_SHARD}"
                )
                sender_key = (source, sender)
                sender_nonce = self.next_sender_nonce.get(sender_key, 0)
                if cross:
                    self.next_sender_nonce[sender_key] = sender_nonce + 1
                tx = TransactionRecord(
                    tx_id=self.next_tx_id,
                    created_wall=scheduled_wall,
                    created_sim=scheduled_sim_time,
                    source_shard=source,
                    dest_shard=dest,
                    cross_shard=cross,
                    measure=scheduled_sim_time >= warmup_end,
                    sender=sender,
                    nonce=sender_nonce,
                    receiver=f"shard-{dest}-receiver-{self.next_tx_id % 64}",
                    amount=1 + (self.next_tx_id % 5),
                    output_index=0,
                )
                self.next_tx_id += 1
                self.metrics.mark_generated(tx)
                self.shard_inboxes[source].put({"kind": "client_tx", "tx": tx})
                if cross and self.case.protocol == "sharder":
                    self.shard_inboxes[dest].put(
                        # The client-side record receives the eventual source
                        # proof-location stamp used by its signed pull request.
                        # This shared-object shortcut is local-emulator state,
                        # not an additional protocol message.
                        {"kind": "claim_intent", "tx": tx}
                    )


class LowerChainNode(ManagedThread):
    DURABLE_SCHEMA_VERSION = "lower-chain-state-v3"

    def __init__(
        self,
        case: RunCase,
        inbox: queue.Queue,
        shard_inboxes: dict[int, queue.Queue],
        metrics: MetricsCollector,
        start_wall: float,
        durable_state_path: Path | None = None,
    ):
        super().__init__(name="lower-chain-node")
        self.case = case
        self.inbox = inbox
        self.shard_inboxes = shard_inboxes
        self.metrics = metrics
        self.start_wall = start_wall
        self.durable_state_path = durable_state_path
        self.capacity_per_round = max(1, case.B_l // case.h)
        self.pending_digests: deque[dict[str, Any]] = deque()
        self.candidate_pool: list[dict[str, Any]] = []
        self.next_version = 1
        self.round_index = 0
        self.shutdown_requested = False
        self.seen_publications: set[str] = set()
        self.finalized_publications: dict[str, dict[str, Any]] = {}
        self.last_ordered_checkpoint_by_shard = {
            shard_id: genesis_certified_checkpoint_hash(EMULATOR_EPOCH, shard_id)
            for shard_id in shard_inboxes
        }
        self.last_ordered_height_by_shard = {
            shard_id: 0 for shard_id in shard_inboxes
        }
        self.certified_successor_by_predecessor: dict[tuple[int, str], str] = {}
        self.rejected_digest_contexts = 0
        self.last_lower_header_hash = genesis_lower_header_hash(EMULATOR_EPOCH)
        self.active_epoch_by_shard = {
            shard_id: EMULATOR_EPOCH for shard_id in shard_inboxes
        }
        self.pending_eocs: deque[dict[str, Any]] = deque()
        self.accepted_eocs: dict[int, dict[str, Any]] = {}
        self.transition_ready = False
        self.pending_epoch_transition: dict[str, Any] | None = None
        self.epoch_transition_acks: set[int] = set()
        if self.durable_state_path is not None and self.durable_state_path.exists():
            self._load_durable_state()

    @property
    def persistent_storage_bytes(self) -> int:
        if self.durable_state_path is None or not self.durable_state_path.exists():
            return 0
        return self.durable_state_path.stat().st_size

    @staticmethod
    def _ordered_message_to_payload(message: dict[str, Any]) -> dict[str, Any]:
        payload = dict(message)
        payload["burn_txs"] = [
            transaction_to_payload(tx) for tx in message["burn_txs"]
        ]
        return payload

    @staticmethod
    def _ordered_message_from_payload(payload: dict[str, Any]) -> dict[str, Any]:
        message = dict(payload)
        try:
            message["burn_txs"] = [
                transaction_from_payload(tx_payload)
                for tx_payload in message["burn_txs"]
            ]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Durable lower finalized publication is malformed.") from exc
        if (
            message.get("kind") != "ordered_burn_block"
            or not burn_digest_context_is_valid(message)
            or not ordered_burn_lower_context_is_valid(message)
        ):
            raise ValueError("Durable lower finalized source context is invalid.")
        return message

    def _durable_payload(self) -> dict[str, Any]:
        return {
            "schema_version": self.DURABLE_SCHEMA_VERSION,
            "shard_ids": sorted(self.shard_inboxes),
            "next_version": self.next_version,
            "round_index": self.round_index,
            "last_lower_header_hash": self.last_lower_header_hash,
            "last_ordered_checkpoint_by_shard": {
                str(key): value
                for key, value in self.last_ordered_checkpoint_by_shard.items()
            },
            "last_ordered_height_by_shard": {
                str(key): value
                for key, value in self.last_ordered_height_by_shard.items()
            },
            "active_epoch_by_shard": {
                str(key): value for key, value in self.active_epoch_by_shard.items()
            },
            "certified_successors": [
                {
                    "source_shard": source_shard,
                    "previous_checkpoint": previous_checkpoint,
                    "successor": successor,
                }
                for (source_shard, previous_checkpoint), successor in sorted(
                    self.certified_successor_by_predecessor.items()
                )
            ],
            # Only finalized IDs survive restart. A merely seen publication is
            # intentionally forgotten because its digest queue is volatile and
            # its source's durable outbox must be allowed to replay it.
            "finalized_publications": {
                publication_id: self._ordered_message_to_payload(message)
                for publication_id, message in self.finalized_publications.items()
            },
            "accepted_eocs": {
                str(key): value for key, value in self.accepted_eocs.items()
            },
            "transition_ready": self.transition_ready,
            "pending_epoch_transition": self.pending_epoch_transition,
            "epoch_transition_acks": sorted(self.epoch_transition_acks),
        }

    def _persist_durable_state(self) -> None:
        if self.durable_state_path is None:
            return
        self.durable_state_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = self.durable_state_path.with_name(
            f"{self.durable_state_path.name}.tmp-{os.getpid()}-{threading.get_ident()}"
        )
        try:
            with temporary_path.open("w", encoding="utf-8", newline="\n") as handle:
                json.dump(
                    self._durable_payload(),
                    handle,
                    sort_keys=True,
                    separators=(",", ":"),
                )
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_path, self.durable_state_path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def _load_durable_state(self) -> None:
        assert self.durable_state_path is not None
        payload = json.loads(self.durable_state_path.read_text(encoding="utf-8"))
        expected_shards = set(self.shard_inboxes)
        if (
            payload.get("schema_version") != self.DURABLE_SCHEMA_VERSION
            or set(map(int, payload.get("shard_ids", []))) != expected_shards
        ):
            raise ValueError("Durable lower-chain schema or shard set is incompatible.")
        try:
            next_version = int(payload["next_version"])
            round_index = int(payload["round_index"])
            last_lower_header_hash = str(payload["last_lower_header_hash"])
            checkpoints = {
                int(key): str(value)
                for key, value in payload["last_ordered_checkpoint_by_shard"].items()
            }
            heights = {
                int(key): int(value)
                for key, value in payload["last_ordered_height_by_shard"].items()
            }
            active_epochs = {
                int(key): int(value)
                for key, value in payload["active_epoch_by_shard"].items()
            }
            accepted_eocs = {
                int(key): dict(value)
                for key, value in payload["accepted_eocs"].items()
            }
            transition_ready = payload["transition_ready"]
            pending_transition_raw = payload["pending_epoch_transition"]
            transition_acks = set(map(int, payload["epoch_transition_acks"]))
            finalized_publications = {
                str(publication_id): self._ordered_message_from_payload(message)
                for publication_id, message in payload[
                    "finalized_publications"
                ].items()
            }
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Durable lower-chain state is malformed.") from exc
        if (
            next_version <= 0
            or round_index < 0
            or not is_sha256_hex(last_lower_header_hash)
            or set(checkpoints) != expected_shards
            or set(heights) != expected_shards
            or set(active_epochs) != expected_shards
            or any(not is_sha256_hex(value) for value in checkpoints.values())
            or any(value < 0 for value in heights.values())
            or any(value <= 0 for value in active_epochs.values())
            or type(transition_ready) is not bool
            or not transition_acks.issubset(expected_shards)
        ):
            raise ValueError("Durable lower-chain state violates scalar invariants.")
        successors: dict[tuple[int, str], str] = {}
        try:
            for record in payload["certified_successors"]:
                key = (
                    int(record["source_shard"]),
                    str(record["previous_checkpoint"]),
                )
                successor = str(record["successor"])
                if (
                    key[0] not in expected_shards
                    or not is_sha256_hex(key[1])
                    or not is_sha256_hex(successor)
                    or key in successors
                ):
                    raise ValueError
                successors[key] = successor
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Durable lower checkpoint successor map is malformed.") from exc
        for source_shard, eoc in accepted_eocs.items():
            if (
                source_shard not in expected_shards
                or not eoc_record_is_valid(
                    eoc,
                    expected_source_shard=source_shard,
                )
                or (
                    source_shard not in transition_acks
                    and eoc.get("tip_hash") != checkpoints[source_shard]
                )
                or (
                    source_shard in transition_acks
                    and active_epochs[source_shard] != int(eoc["epoch"]) + 1
                )
            ):
                raise ValueError("Durable lower EOC state is inconsistent.")
        pending_transition = (
            None if pending_transition_raw is None else dict(pending_transition_raw)
        )
        if pending_transition is None:
            if transition_acks:
                raise ValueError("Lower transition ACKs exist without a transition.")
        else:
            try:
                from_epoch = int(pending_transition["from_epoch"])
                to_epoch = int(pending_transition["to_epoch"])
                seals = list(pending_transition["seals"])
                transition_hash = str(pending_transition["transition_hash"])
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Durable pending lower transition is malformed.") from exc
            if (
                not epoch_transition_seals_are_valid(
                    seals,
                    from_epoch=from_epoch,
                    expected_source_shards=expected_shards,
                )
                or to_epoch != from_epoch + 1
                or transition_hash
                != build_epoch_transition_hash(
                    from_epoch=from_epoch,
                    to_epoch=to_epoch,
                    seals=seals,
                )
                or set(accepted_eocs) != expected_shards
            ):
                raise ValueError("Durable pending lower transition fails its bindings.")
        for publication_id, message in finalized_publications.items():
            if (
                publication_id != message.get("source_publication_id")
                or publication_id
                != build_shard_publication_id(
                    int(message["source_shard"]),
                    int(message["block_height"]),
                    str(message["block_hash"]),
                )
            ):
                raise ValueError("Durable finalized publication ID is inconsistent.")
        self.next_version = next_version
        self.round_index = round_index
        self.last_lower_header_hash = last_lower_header_hash
        self.last_ordered_checkpoint_by_shard = checkpoints
        self.last_ordered_height_by_shard = heights
        self.active_epoch_by_shard = active_epochs
        self.certified_successor_by_predecessor = successors
        self.finalized_publications = finalized_publications
        self.seen_publications = set(finalized_publications)
        self.accepted_eocs = accepted_eocs
        self.transition_ready = transition_ready
        self.pending_epoch_transition = pending_transition
        self.epoch_transition_acks = transition_acks

    def replay_durable_state(self) -> None:
        """Retransmit finalized ordinary/control state after a lower restart."""
        for message in sorted(
            self.finalized_publications.values(),
            key=lambda item: (
                int(item["ordered_version"]),
                int(item["source_shard"]),
                str(item["source_publication_id"]),
            ),
        ):
            self.shard_inboxes[int(message["source_shard"])].put(dict(message))
        if self.pending_epoch_transition is not None:
            for shard_id in self.shard_inboxes:
                if shard_id not in self.epoch_transition_acks:
                    self.shard_inboxes[shard_id].put(
                        dict(self.pending_epoch_transition)
                    )

    def _after_lower_state_commit(self) -> None:
        """Crash-injection boundary after durable lower commit, before send."""

    def reject_digest_context(self, digest: dict[str, Any]) -> None:
        """Reject one context while allowing its durable publication to retry."""
        self.rejected_digest_contexts += 1
        publication_id = digest.get("publication_id")
        if publication_id is not None:
            self.seen_publications.discard(str(publication_id))

    def build_control_lower_context(
        self,
        ordered_leaf: str,
        lower_proposer: str,
    ) -> dict[str, Any]:
        ordered_records_root, padded = build_lower_ordered_records_tree(
            [ordered_leaf]
        )
        start_global_version = self.next_version
        self.next_version += 1
        previous_lower_header_hash = self.last_lower_header_hash
        epoch = min(self.active_epoch_by_shard.values())
        lower_header_hash = build_lower_header_hash(
            epoch=epoch,
            lower_round_index=self.round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            ordered_records_root=ordered_records_root,
            record_count=1,
            start_global_version=start_global_version,
            lower_proposer=lower_proposer,
        )
        finality_certificate = build_finality_certificate(
            epoch=epoch,
            lower_round_index=self.round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            lower_header_hash=lower_header_hash,
            ordered_records_root=ordered_records_root,
            record_count=1,
            start_global_version=start_global_version,
            lower_proposer=lower_proposer,
        )
        self.last_lower_header_hash = lower_header_hash
        return {
            "epoch": epoch,
            "lower_round_index": self.round_index,
            "previous_lower_header_hash": previous_lower_header_hash,
            "lower_header_hash": lower_header_hash,
            "ordered_records_root": ordered_records_root,
            "record_count": 1,
            "record_index": 0,
            "record_witness": build_lower_ordered_record_witness(padded, 0),
            "start_global_version": start_global_version,
            "ordered_version": start_global_version,
            "lower_proposer": lower_proposer,
            "finality_certificate": finality_certificate,
        }

    def process_eoc_batch(self, lower_proposer: str) -> None:
        pending_count = len(self.pending_eocs)
        batch_eocs_by_shard: dict[int, dict[str, Any]] = {}
        conflicted_shards: set[int] = set()
        for _ in range(pending_count):
            eoc = self.pending_eocs.popleft()
            try:
                epoch = int(eoc["epoch"])
                source_shard = int(eoc["source_shard"])
                cutoff_height = int(eoc["cutoff_height"])
                tip_hash = str(eoc["tip_hash"])
                eoc_hash = str(eoc["eoc_hash"])
                eoc_qc = eoc["eoc_quorum_certificate"]
                expected_hash = build_eoc_hash(
                    epoch=epoch,
                    source_shard=source_shard,
                    cutoff_height=cutoff_height,
                    tip_hash=tip_hash,
                )
            except (KeyError, TypeError, ValueError):
                self.rejected_digest_contexts += 1
                continue
            existing = self.accepted_eocs.get(source_shard)
            if (
                source_shard not in self.shard_inboxes
                or epoch != self.active_epoch_by_shard[source_shard]
                or tip_hash != self.last_ordered_checkpoint_by_shard[source_shard]
                or cutoff_height < self.last_ordered_height_by_shard[source_shard]
                or eoc_hash != expected_hash
                or not eoc_record_is_valid(
                    eoc,
                    expected_epoch=epoch,
                    expected_source_shard=source_shard,
                )
                or (existing is not None and existing.get("eoc_hash") != eoc_hash)
            ):
                self.rejected_digest_contexts += 1
                continue
            if existing is not None:
                continue
            candidate_record = {
                "epoch": epoch,
                "source_shard": source_shard,
                "cutoff_height": cutoff_height,
                "tip_hash": tip_hash,
                "eoc_hash": eoc_hash,
                "eoc_quorum_certificate": eoc_qc,
            }
            if source_shard in conflicted_shards:
                self.rejected_digest_contexts += 1
                continue
            prior = batch_eocs_by_shard.get(source_shard)
            if prior is None:
                batch_eocs_by_shard[source_shard] = candidate_record
                continue
            if prior["eoc_hash"] == eoc_hash:
                # Retry of the exact same independently authenticated seal.
                continue
            # Do not make acceptance depend on arrival order when two distinct
            # structurally valid seals for one source reach the same batch.
            del batch_eocs_by_shard[source_shard]
            conflicted_shards.add(source_shard)
            self.rejected_digest_contexts += 2

        accepted_now = list(batch_eocs_by_shard.values())
        if accepted_now:
            accepted_now.sort(key=lambda record: int(record["source_shard"]))
            leaves = [
                build_ordered_eoc_record_commitment(str(record["eoc_hash"]))
                for record in accepted_now
            ]
            ordered_records_root, padded = build_lower_ordered_records_tree(leaves)
            start_global_version = self.next_version
            self.next_version += len(accepted_now)
            previous_lower_header_hash = self.last_lower_header_hash
            epoch = int(accepted_now[0].get("epoch", min(self.active_epoch_by_shard.values())))
            lower_header_hash = build_lower_header_hash(
                epoch=epoch,
                lower_round_index=self.round_index,
                previous_lower_header_hash=previous_lower_header_hash,
                ordered_records_root=ordered_records_root,
                record_count=len(accepted_now),
                start_global_version=start_global_version,
                lower_proposer=lower_proposer,
            )
            finality_certificate = build_finality_certificate(
                epoch=epoch,
                lower_round_index=self.round_index,
                previous_lower_header_hash=previous_lower_header_hash,
                lower_header_hash=lower_header_hash,
                ordered_records_root=ordered_records_root,
                record_count=len(accepted_now),
                start_global_version=start_global_version,
                lower_proposer=lower_proposer,
            )
            self.last_lower_header_hash = lower_header_hash
            for record_index, record in enumerate(accepted_now):
                membership = {
                    "epoch": epoch,
                    "lower_round_index": self.round_index,
                    "previous_lower_header_hash": previous_lower_header_hash,
                    "lower_header_hash": lower_header_hash,
                    "ordered_records_root": ordered_records_root,
                    "record_count": len(accepted_now),
                    "record_index": record_index,
                    "record_witness": build_lower_ordered_record_witness(
                        padded,
                        record_index,
                    ),
                    "start_global_version": start_global_version,
                    "ordered_version": start_global_version + record_index,
                    "lower_proposer": lower_proposer,
                    "finality_certificate": finality_certificate,
                }
                record["lower_membership"] = membership
                self.accepted_eocs[int(record["source_shard"])] = record
        self.transition_ready = len(self.accepted_eocs) == len(self.shard_inboxes)
        if accepted_now:
            self._persist_durable_state()
            self._after_lower_state_commit()

    def process_epoch_transition(self, lower_proposer: str) -> None:
        if self.pending_epoch_transition is not None:
            for shard_id in self.shard_inboxes:
                if shard_id not in self.epoch_transition_acks:
                    self.shard_inboxes[shard_id].put(
                        dict(self.pending_epoch_transition)
                    )
            return
        if not self.transition_ready:
            return
        from_epoch = min(self.active_epoch_by_shard.values())
        if any(epoch != from_epoch for epoch in self.active_epoch_by_shard.values()):
            self.rejected_digest_contexts += 1
            return
        to_epoch = from_epoch + 1
        seals = [self.accepted_eocs[key] for key in sorted(self.accepted_eocs)]
        if not epoch_transition_seals_are_valid(
            seals,
            from_epoch=from_epoch,
            expected_source_shards=set(self.shard_inboxes),
        ):
            self.rejected_digest_contexts += 1
            return
        transition_hash = build_epoch_transition_hash(
            from_epoch=from_epoch,
            to_epoch=to_epoch,
            seals=seals,
        )
        membership = self.build_control_lower_context(
            build_ordered_transition_record_commitment(transition_hash),
            lower_proposer,
        )
        transition_message = {
            "kind": "epoch_transition",
            "from_epoch": from_epoch,
            "to_epoch": to_epoch,
            "seals": seals,
            "transition_hash": transition_hash,
            **membership,
        }
        self.pending_epoch_transition = transition_message
        self.epoch_transition_acks = set()
        self.transition_ready = False
        self._persist_durable_state()
        self._after_lower_state_commit()
        for shard_id in self.shard_inboxes:
            self.shard_inboxes[shard_id].put(dict(transition_message))

    def handle_epoch_transition_ack(self, message: dict[str, Any]) -> None:
        transition = self.pending_epoch_transition
        if transition is None:
            return
        try:
            source_shard = int(message["source_shard"])
            from_epoch = int(message["from_epoch"])
            to_epoch = int(message["to_epoch"])
            transition_hash = str(message["transition_hash"])
            eoc_hash = str(message["eoc_hash"])
            ack_auth = str(message["ack_auth"])
        except (KeyError, TypeError, ValueError):
            self.rejected_digest_contexts += 1
            return
        seal = self.accepted_eocs.get(source_shard)
        expected_auth = build_mock_epoch_transition_ack_auth(
            source_shard=source_shard,
            from_epoch=from_epoch,
            to_epoch=to_epoch,
            transition_hash=transition_hash,
            eoc_hash=eoc_hash,
        )
        if (
            source_shard not in self.shard_inboxes
            or seal is None
            or from_epoch != int(transition["from_epoch"])
            or to_epoch != int(transition["to_epoch"])
            or transition_hash != str(transition["transition_hash"])
            or eoc_hash != str(seal["eoc_hash"])
            or ack_auth != expected_auth
        ):
            self.rejected_digest_contexts += 1
            return
        self.epoch_transition_acks.add(source_shard)
        self.active_epoch_by_shard[source_shard] = to_epoch
        if self.epoch_transition_acks == set(self.shard_inboxes):
            self.accepted_eocs = {}
            self.pending_epoch_transition = None
            self.epoch_transition_acks = set()
        self._persist_durable_state()
        self._after_lower_state_commit()

    def handle_message(self, message: dict[str, Any]) -> None:
        kind = message["kind"]
        if kind == "eoc_publication":
            if self.pending_epoch_transition is not None:
                try:
                    source_shard = int(message["source_shard"])
                    eoc_hash = str(message["eoc_hash"])
                except (KeyError, TypeError, ValueError):
                    self.rejected_digest_contexts += 1
                    return
                accepted = self.accepted_eocs.get(source_shard)
                if (
                    accepted is not None
                    and eoc_hash == accepted.get("eoc_hash")
                    and eoc_record_is_valid(
                        message,
                        expected_epoch=int(
                            self.pending_epoch_transition["from_epoch"]
                        ),
                        expected_source_shard=source_shard,
                    )
                ):
                    self.shard_inboxes[source_shard].put(
                        dict(self.pending_epoch_transition)
                    )
                    return
            self.pending_eocs.append(dict(message))
            return
        if kind == "epoch_transition_ack":
            self.handle_epoch_transition_ack(message)
            return
        if kind == "candidate":
            self.candidate_pool.append(message)
            return
        if kind == "digest":
            self.pending_digests.append(message)
            return
        if kind != "shard_block_publication":
            raise ValueError(f"Unsupported lower-chain message: {kind}")

        try:
            publication_id = str(message["publication_id"])
            source_shard = int(message["source_shard"])
            block_height = int(message["block_height"])
            block_hash = str(message["block_hash"])
            candidate = dict(message["candidate"])
        except (KeyError, TypeError, ValueError):
            self.rejected_digest_contexts += 1
            return
        if (
            source_shard not in self.shard_inboxes
            or block_height <= 0
            or not is_sha256_hex(block_hash)
            or publication_id
            != build_shard_publication_id(source_shard, block_height, block_hash)
            or candidate.get("source_shard") != source_shard
            or candidate.get("block_hash") != block_hash
        ):
            self.rejected_digest_contexts += 1
            return
        finalized = self.finalized_publications.get(publication_id)
        if finalized is not None:
            if int(finalized["source_shard"]) != source_shard:
                self.rejected_digest_contexts += 1
                return
            self.shard_inboxes[source_shard].put(dict(finalized))
            return
        if publication_id in self.seen_publications:
            return

        digest = message.get("digest")
        if digest is not None and (
            not isinstance(digest, dict)
            or digest.get("source_shard") != source_shard
            or digest.get("block_height") != block_height
            or digest.get("block_hash") != block_hash
        ):
            self.rejected_digest_contexts += 1
            return
        self.seen_publications.add(publication_id)
        self.candidate_pool.append(candidate)
        if digest is None:
            self.shard_inboxes[source_shard].put(
                {
                    "kind": "block_publication_ack",
                    "publication_id": publication_id,
                }
            )
            return
        durable_digest = dict(digest)
        durable_digest["publication_id"] = publication_id
        self.pending_digests.append(durable_digest)

    def run_impl(self) -> None:
        self.replay_durable_state()
        round_interval_real = self.case.T_l * self.case.time_scale
        next_round_deadline = self.start_wall + round_interval_real

        while not self.shutdown_requested and not self.stop_requested():
            now = time.monotonic()
            while (
                now >= next_round_deadline
                and not self.shutdown_requested
                and not self.stop_requested()
            ):
                self.process_round()
                next_round_deadline += round_interval_real
                now = time.monotonic()

            timeout = max(0.0, next_round_deadline - time.monotonic())
            try:
                message = self.inbox.get(timeout=timeout)
                if message["kind"] == "shutdown":
                    self.shutdown_requested = True
                    continue
                self.handle_message(message)
            except queue.Empty:
                # The next loop iteration services every elapsed deadline.
                # Rounds must not depend on the inbox becoming empty: under
                # sustained publication traffic that would starve ordering.
                continue

        self.metrics.record_ordering_queue_end(len(self.pending_digests))

    def process_round(self) -> None:
        self.round_index += 1
        queue_len_before = len(self.pending_digests)
        candidate_pool_size = len(self.candidate_pool)
        had_candidate = (
            candidate_pool_size > 0
            or bool(self.pending_eocs)
            or self.transition_ready
            or self.pending_epoch_transition is not None
        )

        selected_miner: str | None = None
        if self.candidate_pool:
            selected = min(
                self.candidate_pool,
                key=lambda candidate: (
                    float(candidate["vrf_score"]),
                    float(candidate["announced_at_wall"]),
                    str(candidate["miner_id"]),
                ),
            )
            selected_miner = str(selected["miner_id"])

        self.metrics.record_lower_chain_round(
            candidate_pool_size=candidate_pool_size,
            queue_len_before=queue_len_before,
            had_candidate=had_candidate,
        )
        if not had_candidate:
            self.candidate_pool.clear()
            return

        ordered_at_wall = time.monotonic()
        ordered_count = 0
        accepted_records: list[tuple[dict[str, Any], int]] = []
        digests_available = len(self.pending_digests)
        for _ in range(digests_available):
            if ordered_count >= min(
                self.capacity_per_round,
                LOWER_SOURCE_RECORD_CAPACITY,
            ):
                break
            digest = self.pending_digests.popleft()
            if not burn_digest_context_is_valid(digest):
                self.reject_digest_context(digest)
                continue
            source_shard = int(digest["source_shard"])
            block_height = int(digest["block_height"])
            previous_checkpoint = str(
                digest["previous_certified_checkpoint_hash"]
            )
            checkpoint_hash = str(digest["certified_checkpoint_hash"])
            if (
                source_shard not in self.shard_inboxes
                or int(digest["epoch"]) != self.active_epoch_by_shard[source_shard]
                # An accepted EOC closes the old committee at its sealed tip.
                # No ordinary old-epoch successor can enter while the lower
                # chain waits for the remaining shards and transition FC.
                or (
                    source_shard in self.accepted_eocs
                    and int(digest["epoch"])
                    == int(self.accepted_eocs[source_shard]["epoch"])
                )
                or previous_checkpoint
                != self.last_ordered_checkpoint_by_shard[source_shard]
                or block_height <= self.last_ordered_height_by_shard[source_shard]
            ):
                # The lower emulator accepts only a contiguous, monotone prefix
                # of each source's declared checkpoint chain.
                self.reject_digest_context(digest)
                continue
            predecessor_key = (source_shard, previous_checkpoint)
            known_successor = self.certified_successor_by_predecessor.get(
                predecessor_key
            )
            if known_successor is not None and known_successor != checkpoint_hash:
                self.reject_digest_context(digest)
                continue

            ordered_version = self.next_version
            self.next_version += 1
            ordered_count += 1
            accepted_records.append((digest, ordered_version))
            self.certified_successor_by_predecessor[
                predecessor_key
            ] = checkpoint_hash
            self.last_ordered_checkpoint_by_shard[source_shard] = checkpoint_hash
            self.last_ordered_height_by_shard[source_shard] = block_height

        if not accepted_records:
            self.candidate_pool.clear()
            lower_proposer = str(selected_miner or "lower-control")
            if self.pending_eocs:
                self.process_eoc_batch(lower_proposer)
            elif self.transition_ready or self.pending_epoch_transition is not None:
                self.process_epoch_transition(lower_proposer)
            return

        record_leaves = [
            build_ordered_source_record_commitment(
                scid=str(digest["certified_checkpoint_hash"]),
            )
            for digest, _ordered_version in accepted_records
        ]
        ordered_records_root, _padded_record_leaves, ordered_record_levels = (
            build_lower_ordered_records_tree_with_levels(record_leaves)
        )
        block_epoch = int(accepted_records[0][0]["epoch"])
        start_global_version = accepted_records[0][1]
        previous_lower_header_hash = self.last_lower_header_hash
        lower_proposer = str(selected_miner)
        lower_header_hash = build_lower_header_hash(
            epoch=block_epoch,
            lower_round_index=self.round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            ordered_records_root=ordered_records_root,
            record_count=len(accepted_records),
            start_global_version=start_global_version,
            lower_proposer=lower_proposer,
        )
        finality_certificate = build_finality_certificate(
            epoch=block_epoch,
            lower_round_index=self.round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            lower_header_hash=lower_header_hash,
            ordered_records_root=ordered_records_root,
            record_count=len(accepted_records),
            start_global_version=start_global_version,
            lower_proposer=lower_proposer,
        )
        self.last_lower_header_hash = lower_header_hash

        outbound_messages: list[tuple[int, dict[str, Any]]] = []
        for record_index, (digest, ordered_version) in enumerate(accepted_records):
            burn_txs: list[TransactionRecord] = digest["burn_txs"]
            for tx in burn_txs:
                tx.ordered_wall = ordered_at_wall
                tx.ordered_version = ordered_version
                tx.claim_key = tx.burn_output().claim_key
            self.metrics.record_ordered_digest(len(burn_txs))
            ordered_message = {
                "kind": "ordered_burn_block",
                "source_publication_id": digest.get("publication_id"),
                "ordered_version": ordered_version,
                "ordered_at_wall": ordered_at_wall,
                "burn_output_root": digest["burn_output_root"],
                "burn_witnesses": digest["burn_witnesses"],
                "block_hash": digest["block_hash"],
                "block_height": digest["block_height"],
                "source_shard": digest["source_shard"],
                "previous_certified_checkpoint_hash": digest[
                    "previous_certified_checkpoint_hash"
                ],
                "certified_checkpoint_hash": digest["certified_checkpoint_hash"],
                "source_certificate": digest["source_certificate"],
                "burn_txs": burn_txs,
                "lower_round_index": self.round_index,
                "epoch": block_epoch,
                "previous_lower_header_hash": previous_lower_header_hash,
                "lower_header_hash": lower_header_hash,
                "ordered_records_root": ordered_records_root,
                "record_count": len(accepted_records),
                "record_index": record_index,
                "record_witness": build_lower_ordered_record_witness_from_levels(
                    ordered_record_levels,
                    record_index,
                ),
                "start_global_version": start_global_version,
                "lower_proposer": lower_proposer,
                "finality_certificate": finality_certificate,
            }
            publication_id = digest.get("publication_id")
            if publication_id is not None:
                self.finalized_publications[str(publication_id)] = dict(ordered_message)
            outbound_messages.append((int(digest["source_shard"]), ordered_message))

        self._persist_durable_state()
        self._after_lower_state_commit()
        for source_shard, ordered_message in outbound_messages:
            self.shard_inboxes[source_shard].put(ordered_message)

        self.candidate_pool.clear()


class ShardNode(ManagedThread):
    def __init__(
        self,
        shard_id: int,
        case: RunCase,
        inbox: Any,
        lower_chain_inbox: queue.Queue,
        shard_inboxes: dict[int, Any],
        metrics: MetricsCollector,
        start_wall: float,
        shard_state_path: Path | None = None,
        destination_state_path: Path | None = None,
        source_state_path: Path | None = None,
    ):
        super().__init__(name=f"shard-node-{shard_id}")
        self.shard_id = shard_id
        self.case = case
        self.inbox = inbox
        self.lower_chain_inbox = lower_chain_inbox
        self.shard_inboxes = shard_inboxes
        self.metrics = metrics
        self.start_wall = start_wall
        self.pending_txs: deque[TransactionRecord] = deque()
        self.pending_claims: deque[PendingClaim] = deque()
        self.reserved_claims: dict[ClaimKey, PendingClaim] = {}
        self.pending_claim_intents: dict[ClaimKey, TransactionRecord] = {}
        self.issued_claim_requests: dict[str, dict[str, Any]] = {}
        self.served_claim_requests: set[str] = set()
        self.live_claim_retry_tokens: dict[ClaimKey, int] = {}
        legacy_paths = {
            path for path in (destination_state_path, source_state_path) if path is not None
        }
        if shard_state_path is not None and legacy_paths:
            raise ValueError("Use one unified shard_state_path, not component paths.")
        if len(legacy_paths) > 1:
            raise ValueError("Source and destination state require one shared path.")
        selected_state_path = shard_state_path or next(iter(legacy_paths), None)
        self.state_store = AtomicShardStateStore(
            shard_id=shard_id,
            storage_path=selected_state_path,
        )
        self.destination_ledger = DestinationLedger(shard_id=shard_id)
        self.source_ledger = SourceLedger(shard_id=shard_id)
        self.destination_ledger.install_candidate(
            self.state_store.destination_balances,
            self.state_store.destination_receipts,
        )
        self.source_ledger.install_candidate(
            self.state_store.source_accounts,
            self.state_store.source_burn_receipts,
        )
        if case.protocol == "sharder":
            for sender_index in range(WORKLOAD_SENDERS_PER_SHARD):
                self.source_ledger.register_genesis_account(
                    f"shard-{shard_id}-cross-sender-{sender_index}"
                )
        self.scheduled_actions: list[
            tuple[float, int, str, Callable[[], None]]
        ] = []
        self.next_action_id = 0
        self.scheduled_action_created_counts = {
            kind: 0 for kind in SCHEDULED_ACTION_KINDS
        }
        self.scheduled_action_executed_counts = {
            kind: 0 for kind in SCHEDULED_ACTION_KINDS
        }
        self.inbox_handled_counts = {kind: 0 for kind in INBOX_MESSAGE_KINDS}
        self.proof_receipt_batch_commit_count = 0
        self.proof_receipt_batch_item_count = 0
        self.proof_receipt_transition_count = 0
        self.claim_request_batch_commit_count = 0
        self.claim_request_batch_item_count = 0
        self.claim_request_waiter_transition_count = 0
        self.pending_durable_control_messages: dict[
            str, dict[tuple[str, str], dict[str, Any]]
        ] = {
            "claim_request": {},
            "proof_receipt": {},
        }
        self.live_durable_control_flush_token: int | None = None
        self.next_durable_control_flush_token = 0
        self.outbox_retry_scheduled: set[str] = set()
        self.shutdown_requested = False
        self.block_height = self.state_store.block_height
        self.last_state_root = self.state_store.state_root
        self.miner_ids = [
            f"shard{shard_id}-miner{miner_index}"
            for miner_index in range(case.miner_pool_per_shard)
        ]
        self.miner_rng = random.Random(case.seed * 10_000 + shard_id * 97 + 1)
        self.network_rng = random.Random(case.seed * 10_000 + shard_id * 97 + 2)
        self.interior_block_deadline_count = half_open_periodic_deadline_count(
            case.warmup_sec + case.measure_sec + case.drain_sec,
            case.T_u / case.w,
        )
        self.horizon_wall = self.start_wall + (
            case.warmup_sec + case.measure_sec + case.drain_sec
        ) * case.time_scale
        self._horizon_stop_requested = threading.Event()
        self.stop_catchup_block_count = 0
        # 2PC lock state — separate pools to avoid source/dest deadlock
        self.src_lock_available: int = case.c_lock
        self.src_lock_waiting: deque[Callable[[], None]] = deque()
        self.dst_lock_available: int = case.c_lock
        self.dst_lock_waiting: deque[Callable[[], None]] = deque()

    def now_sim(self) -> float:
        return (time.monotonic() - self.start_wall) / self.case.time_scale

    def request_horizon_stop(self) -> None:
        """Stop at D after closing only the predeclared interior block slots."""
        self._horizon_stop_requested.set()
        self.request_stop()

    @property
    def claimed_keys(self) -> set[ClaimKey]:
        """Backward-compatible view of committed (not merely reserved) keys."""
        return self.destination_ledger.consumed_keys

    def schedule_action(
        self,
        delay_sim_sec: float,
        action: Callable[[], None],
        *,
        action_kind: str = "other",
    ) -> int:
        if action_kind not in self.scheduled_action_created_counts:
            action_kind = "other"
        deadline = time.monotonic() + delay_sim_sec * self.case.time_scale
        action_id = self.next_action_id
        heapq.heappush(
            self.scheduled_actions,
            (deadline, action_id, action_kind, action),
        )
        self.scheduled_action_created_counts[action_kind] += 1
        self.next_action_id += 1
        return action_id

    def run_due_actions(self, limit: int = CONTROL_PRIORITY_BURST_LIMIT) -> int:
        if limit <= 0:
            return 0
        executed = 0
        now = time.monotonic()
        while (
            self.scheduled_actions
            and self.scheduled_actions[0][0] <= now
            and not self.stop_requested()
            and executed < limit
        ):
            _, _, action_kind, action = heapq.heappop(self.scheduled_actions)
            self.scheduled_action_executed_counts[action_kind] += 1
            action()
            executed += 1
            now = time.monotonic()
        return executed

    def sample_network_latency(self) -> float:
        while True:
            value = self.network_rng.gauss(self.case.mu_n, self.case.sigma_n)
            if value > 0.0:
                return value

    def publish_outbox_record(self, record: dict[str, Any]) -> None:
        publication_id = str(record["publication_id"])
        if record["kind"] == "eoc":
            self.lower_chain_inbox.put(
                {
                    "kind": "eoc_publication",
                    "publication_id": publication_id,
                    "epoch": int(record["epoch"]),
                    "source_shard": self.shard_id,
                    "cutoff_height": int(record["cutoff_height"]),
                    "tip_hash": str(record["tip_hash"]),
                    "eoc_hash": str(record["eoc_hash"]),
                    "eoc_quorum_certificate": dict(
                        record["eoc_quorum_certificate"]
                    ),
                }
            )
            self.schedule_durable_outbox_retry(publication_id)
            return
        if record["kind"] == "shard_block":
            digest_payload = record.get("digest")
            digest_message: dict[str, Any] | None = None
            if digest_payload is not None:
                digest_message = dict(digest_payload)
                digest_message["burn_txs"] = [
                    transaction_from_payload(payload)
                    for payload in digest_message["burn_txs"]
                ]
            self.lower_chain_inbox.put(
                {
                    "kind": "shard_block_publication",
                    "publication_id": publication_id,
                    "source_shard": self.shard_id,
                    "block_height": int(record["block_height"]),
                    "block_hash": str(record["block_hash"]),
                    "candidate": dict(record["candidate"]),
                    "digest": digest_message,
                }
            )
            self.metrics.record_candidate_announcement()
            if digest_message is not None:
                self.metrics.record_digest_submission(len(digest_message["burn_txs"]))
            self.schedule_durable_outbox_retry(publication_id)
            return

        raise ValueError("Only certified source records may use the durable outbox.")

    def schedule_durable_outbox_retry(self, publication_id: str) -> None:
        """Keep every durable source/EOC task live until its state transition clears it."""
        if publication_id in self.outbox_retry_scheduled:
            return
        self.outbox_retry_scheduled.add(publication_id)
        retry_delay = max(2.0 * self.case.T_l, 4.0 * self.case.mu_n, 0.001)
        self.schedule_action(
            retry_delay,
            lambda item=publication_id: self.retry_durable_outbox_record(item),
            action_kind="durable_outbox_retry",
        )

    def retry_durable_outbox_record(self, publication_id: str) -> None:
        """Timer target used to recover lower receipt-before-finality loss."""
        self.outbox_retry_scheduled.discard(publication_id)
        record = self.state_store.outbox_records.get(publication_id)
        if record is None:
            return
        if record["kind"] == "source_certification":
            record = self.state_store.certify_source_publication(publication_id)
        self.publish_outbox_record(record)

    def replay_durable_outbox(self) -> None:
        records = sorted(
            self.state_store.outbox_records.values(),
            key=lambda record: (
                (
                    0
                    if record["kind"] in {
                        "source_certification",
                        "shard_block",
                    }
                    else 1
                ),
                (
                    int(record["block_height"])
                    if record["kind"] in {"source_certification", "shard_block"}
                    else 0
                ),
                str(record["publication_id"]),
            ),
        )
        for record in records:
            if record["kind"] == "source_certification":
                record = self.state_store.certify_source_publication(
                    str(record["publication_id"])
                )
            self.publish_outbox_record(record)

    def run_impl(self) -> None:
        self.replay_durable_outbox()
        self.serve_ready_claim_request_waiters()
        block_interval_real = (self.case.T_u / self.case.w) * self.case.time_scale

        while not self.shutdown_requested and not self.stop_requested():
            now = time.monotonic()
            while (
                self.block_height < self.interior_block_deadline_count
                and now
                >= self.start_wall
                + (self.block_height + 1) * block_interval_real
                and not self.shutdown_requested
                and not self.stop_requested()
            ):
                self.produce_block()
                now = time.monotonic()

            # Timers are also bounded so a retry burst cannot indefinitely
            # postpone inbox data or the next anchored block deadline.
            self.run_due_actions()

            if self.stop_requested():
                break

            next_deadline = time.monotonic() + 0.100
            if self.block_height < self.interior_block_deadline_count:
                next_deadline = min(
                    next_deadline,
                    self.start_wall
                    + (self.block_height + 1) * block_interval_real,
                )
            if self.scheduled_actions:
                next_deadline = min(next_deadline, self.scheduled_actions[0][0])

            timeout = max(0.0, next_deadline - time.monotonic())
            try:
                message = self.inbox.get(timeout=timeout)
                if message["kind"] == "shutdown":
                    self.shutdown_requested = True
                    continue
                if self.handle_batched_control_message(message):
                    continue
                self.handle_message(message)
            except queue.Empty:
                # The next loop iteration services every elapsed deadline.
                # Block production must not depend on a busy inbox draining.
                continue

        # Do not let volatile precommit control batches disappear behind the
        # post-join snapshot.  This closure is included in resource accounting;
        # transaction completions after D remain excluded by their real timestamp.
        self.flush_durable_control_messages()
        if self._horizon_stop_requested.is_set():
            # The harness requests stop at D. Finish only the anchored shard
            # deadlines k with k*(T_u/w) < D; k at exactly D is inadmissible.
            # Each successful produce_block call records its physical completion
            # relative to D, including a block already in flight when D passed.
            while self.block_height < self.interior_block_deadline_count:
                previous_height = self.block_height
                self.produce_block()
                if self.block_height != previous_height + 1:
                    raise RuntimeError(
                        "Shard block production did not advance exactly one height."
                    )

    def try_acquire_src_lock(self, callback: Callable[[], None]) -> None:
        if self.src_lock_available > 0:
            self.src_lock_available -= 1
            callback()
        else:
            self.src_lock_waiting.append(callback)

    def release_src_lock(self) -> None:
        self.src_lock_available += 1
        if self.src_lock_waiting:
            pending = self.src_lock_waiting.popleft()
            self.src_lock_available -= 1
            pending()

    def try_acquire_dst_lock(self, callback: Callable[[], None]) -> None:
        if self.dst_lock_available > 0:
            self.dst_lock_available -= 1
            callback()
        else:
            self.dst_lock_waiting.append(callback)

    def release_dst_lock(self) -> None:
        self.dst_lock_available += 1
        if self.dst_lock_waiting:
            pending = self.dst_lock_waiting.popleft()
            self.dst_lock_available -= 1
            pending()

    def handle_message(self, message: dict[str, Any]) -> None:
        kind = message["kind"]
        self.inbox_handled_counts[
            kind if kind in self.inbox_handled_counts else "other"
        ] += 1
        if kind == "client_tx":
            tx: TransactionRecord = message["tx"]
            self.pending_txs.append(tx)
            return
        if kind == "ordered_burn_block":
            self.handle_ordered_burn_block(message)
            return
        if kind == "claim_intent":
            self.handle_claim_intent(message)
            return
        if kind == "claim_request":
            self.handle_claim_request(message)
            return
        if kind == "epoch_transition":
            self.handle_epoch_transition(message)
            return
        if kind in {"proof", "proof_response"}:
            self.handle_proof(message)
            return
        if kind == "block_publication_ack":
            self.state_store.acknowledge_candidate_publication(
                str(message["publication_id"])
            )
            return
        if kind == "proof_receipt":
            self.handle_proof_receipt(message)
            return
        if kind == "2pc_prepare":
            self.handle_2pc_prepare(message)
            return
        if kind == "2pc_vote":
            self.handle_2pc_vote(message)
            return
        if kind == "2pc_commit":
            self.handle_2pc_commit(message)
            return
        if kind == "2pc_ack":
            self.handle_2pc_ack(message)
            return
        raise ValueError(f"Unsupported shard message: {kind}")

    def handle_batched_control_message(self, message: dict[str, Any]) -> bool:
        """Coalesce durable pull-control items on the actual shard inbox.

        Only shard inboxes use :class:`BoundedPriorityInbox`; the lower-chain
        queue never owns claim waiters or destination receipts.  Keeping the
        batching hook here prevents the configured 64-item atomic interface
        from silently degenerating into one full-document fsync per message.
        Items are held for one bounded simulation-time window (or until the cap)
        before persistence; they remain reported as pending inbox work.
        """
        batch_kind = str(message.get("kind", ""))
        if (
            batch_kind not in {"claim_request", "proof_receipt"}
            or not isinstance(self.inbox, BoundedPriorityInbox)
        ):
            return False
        message_batch = [message]
        message_batch.extend(
            self.inbox.drain_consecutive_kind(
                batch_kind,
                PROOF_RECEIPT_BATCH_LIMIT - 1,
            )
        )
        self.buffer_durable_control_messages(batch_kind, message_batch)
        return True

    def buffer_durable_control_messages(
        self,
        batch_kind: str,
        messages: list[dict[str, Any]],
    ) -> None:
        if batch_kind not in self.pending_durable_control_messages or not messages:
            raise ValueError("Durable control batching received an unsupported batch.")
        self.inbox_handled_counts[batch_kind] += len(messages)
        if batch_kind == "claim_request" and not all(
            self.claim_request_envelope_is_valid(item) for item in messages
        ):
            self.metrics.record_proof_validation_failure()
            return
        pending = self.pending_durable_control_messages[batch_kind]
        for message in messages:
            try:
                key = (str(message["request_id"]), str(message["claim_key"]))
            except (KeyError, TypeError, ValueError):
                self.metrics.record_proof_validation_failure()
                continue
            existing = pending.get(key)
            if existing is not None and existing != message:
                self.metrics.record_proof_validation_failure()
                continue
            pending[key] = dict(message)

        pending_total = sum(
            len(items) for items in self.pending_durable_control_messages.values()
        )
        if pending_total >= PROOF_RECEIPT_BATCH_LIMIT:
            self.flush_durable_control_messages()
            return
        if pending_total and self.live_durable_control_flush_token is None:
            token = self.next_durable_control_flush_token
            self.next_durable_control_flush_token += 1
            self.live_durable_control_flush_token = token
            self.schedule_action(
                DURABLE_CONTROL_BATCH_WINDOW_SIM_SEC,
                lambda expected=token: self.flush_durable_control_messages(expected),
                action_kind="other",
            )

    def flush_durable_control_messages(self, expected_token: int | None = None) -> None:
        """Persist every buffered kind in bounded, failure-atomic batches."""
        if (
            expected_token is not None
            and expected_token != self.live_durable_control_flush_token
        ):
            return
        self.live_durable_control_flush_token = None
        for batch_kind in ("claim_request", "proof_receipt"):
            pending = self.pending_durable_control_messages[batch_kind]
            while pending:
                keys = list(pending)[:PROOF_RECEIPT_BATCH_LIMIT]
                batch = [pending[key] for key in keys]
                if batch_kind == "claim_request":
                    self.handle_claim_requests(batch)
                else:
                    self.handle_proof_receipts(batch)
                for key in keys:
                    pending.pop(key, None)

    # ---- 2PC handlers ----

    def initiate_2pc(self, tx: TransactionRecord) -> None:
        """Acquire source lock, then send prepare to destination."""
        tx.burn_included_wall = time.monotonic()

        def on_source_lock_acquired() -> None:
            tx.lock_acquired_wall = time.monotonic()
            delay = self.sample_network_latency()
            self.schedule_action(
                delay,
                lambda: self.shard_inboxes[tx.dest_shard].put(
                    {"kind": "2pc_prepare", "tx": tx, "source_shard": self.shard_id}
                ),
                action_kind="2pc_message",
            )

        self.try_acquire_src_lock(on_source_lock_acquired)

    def handle_2pc_prepare(self, message: dict[str, Any]) -> None:
        tx: TransactionRecord = message["tx"]

        def on_dest_lock_acquired() -> None:
            delay = self.sample_network_latency()
            self.schedule_action(
                delay,
                lambda: self.shard_inboxes[tx.source_shard].put(
                    {"kind": "2pc_vote", "tx": tx, "dest_shard": self.shard_id}
                ),
                action_kind="2pc_message",
            )

        self.try_acquire_dst_lock(on_dest_lock_acquired)

    def handle_2pc_vote(self, message: dict[str, Any]) -> None:
        tx: TransactionRecord = message["tx"]
        delay = self.sample_network_latency()
        self.schedule_action(
            delay,
            lambda: self.shard_inboxes[tx.dest_shard].put(
                {"kind": "2pc_commit", "tx": tx, "source_shard": self.shard_id}
            ),
            action_kind="2pc_message",
        )

    def handle_2pc_commit(self, message: dict[str, Any]) -> None:
        tx: TransactionRecord = message["tx"]
        tx.claim_included_wall = time.monotonic()
        self.release_dst_lock()
        delay = self.sample_network_latency()
        self.schedule_action(
            delay,
            lambda: self.shard_inboxes[tx.source_shard].put(
                {"kind": "2pc_ack", "tx": tx, "dest_shard": self.shard_id}
            ),
            action_kind="2pc_message",
        )

    def handle_2pc_ack(self, message: dict[str, Any]) -> None:
        tx: TransactionRecord = message["tx"]
        self.release_src_lock()
        self.metrics.record_2pc_messages()
        self.metrics.mark_2pc_cross_completed(tx, time.monotonic())

    # ---- Sharder handlers ----

    def begin_epoch_freeze(self) -> dict[str, Any]:
        """Durably stop old-epoch burn admission before draining its suffix."""
        epoch_control = dict(self.state_store.epoch_control)
        if epoch_control.get("phase") != "ACTIVE":
            return epoch_control
        candidate_epoch_control = {
            **epoch_control,
            "phase": "FREEZING",
            "freeze_cutoff_height": self.state_store.block_height,
            "sealed": False,
            "eoc": None,
        }
        self.state_store.commit_epoch_control(
            candidate_epoch_control,
            {
                key: dict(value)
                for key, value in self.state_store.outbox_records.items()
            },
        )
        return candidate_epoch_control

    def seal_source_epoch(self) -> dict[str, Any]:
        epoch_control = dict(self.state_store.epoch_control)
        if epoch_control.get("phase") == "SEALED":
            eoc = epoch_control.get("eoc")
            if not isinstance(eoc, dict):
                raise ValueError("Sealed epoch is missing its durable EOC.")
            return eoc
        if epoch_control.get("phase") == "ACTIVE":
            epoch_control = self.begin_epoch_freeze()
        if epoch_control.get("phase") != "FREEZING":
            raise ValueError("Epoch must be durably freezing before it can seal.")
        if any(
            record.get("kind") == "source_certification"
            or (
                record.get("kind") == "shard_block"
                and record.get("digest") is not None
            )
            for record in self.state_store.outbox_records.values()
        ):
            raise ValueError(
                "Epoch is freezing; cannot seal before every admitted burn is "
                "source-certified and lower-finalized."
            )
        epoch = int(epoch_control["current_epoch"])
        cutoff_height = int(epoch_control["freeze_cutoff_height"])
        tip_hash = self.state_store.certified_checkpoint_hash
        eoc_hash = build_eoc_hash(
            epoch=epoch,
            source_shard=self.shard_id,
            cutoff_height=cutoff_height,
            tip_hash=tip_hash,
        )
        eoc_record = {
            "publication_id": eoc_hash,
            "kind": "eoc",
            "epoch": epoch,
            "source_shard": self.shard_id,
            "cutoff_height": cutoff_height,
            "tip_hash": tip_hash,
            "eoc_hash": eoc_hash,
            "eoc_quorum_certificate": build_mock_eoc_quorum_certificate(
                epoch=epoch,
                source_shard=self.shard_id,
                eoc_hash=eoc_hash,
            ),
        }
        candidate_epoch_control = {
            **epoch_control,
            "phase": "SEALED",
            "sealed": True,
            "eoc": eoc_record,
        }
        candidate_outbox = {
            key: dict(value) for key, value in self.state_store.outbox_records.items()
        }
        candidate_outbox[eoc_hash] = eoc_record
        self.state_store.commit_epoch_control(
            candidate_epoch_control,
            candidate_outbox,
        )
        self.publish_outbox_record(eoc_record)
        return eoc_record

    def send_epoch_transition_ack(
        self,
        *,
        from_epoch: int,
        to_epoch: int,
        transition_hash: str,
        eoc_hash: str,
    ) -> None:
        self.lower_chain_inbox.put(
            {
                "kind": "epoch_transition_ack",
                "source_shard": self.shard_id,
                "from_epoch": from_epoch,
                "to_epoch": to_epoch,
                "transition_hash": transition_hash,
                "eoc_hash": eoc_hash,
                "ack_auth": build_mock_epoch_transition_ack_auth(
                    source_shard=self.shard_id,
                    from_epoch=from_epoch,
                    to_epoch=to_epoch,
                    transition_hash=transition_hash,
                    eoc_hash=eoc_hash,
                ),
            }
        )

    def handle_epoch_transition(self, message: dict[str, Any]) -> None:
        try:
            from_epoch = int(message["from_epoch"])
            to_epoch = int(message["to_epoch"])
            seals = list(message["seals"])
            transition_hash = str(message["transition_hash"])
            lower_round_index = int(message["lower_round_index"])
            previous_lower_header_hash = str(
                message["previous_lower_header_hash"]
            )
            lower_header_hash = str(message["lower_header_hash"])
            ordered_records_root = str(message["ordered_records_root"])
            record_count = int(message["record_count"])
            record_index = int(message["record_index"])
            record_witness = hash_witness_from_payload(
                message["record_witness"],
                expected_depth=LOWER_SOURCE_RECORD_TREE_DEPTH,
            )
            start_global_version = int(message["start_global_version"])
            ordered_version = int(message["ordered_version"])
            lower_proposer = str(message["lower_proposer"])
            finality_certificate = message["finality_certificate"]
        except (KeyError, TypeError, ValueError):
            self.metrics.record_proof_validation_failure()
            return
        if not epoch_transition_seals_are_valid(
            seals,
            from_epoch=from_epoch,
            expected_source_shards=set(self.shard_inboxes),
        ):
            self.metrics.record_proof_validation_failure()
            return
        try:
            expected_transition_hash = build_epoch_transition_hash(
                from_epoch=from_epoch,
                to_epoch=to_epoch,
                seals=seals,
            )
        except (KeyError, TypeError, ValueError):
            self.metrics.record_proof_validation_failure()
            return
        transition_leaf = build_ordered_transition_record_commitment(
            transition_hash
        )
        expected_header = build_lower_header_hash(
            epoch=from_epoch,
            lower_round_index=lower_round_index,
            previous_lower_header_hash=previous_lower_header_hash,
            ordered_records_root=ordered_records_root,
            record_count=record_count,
            start_global_version=start_global_version,
            lower_proposer=lower_proposer,
        )
        epoch_control = self.state_store.epoch_control
        own_eoc = epoch_control.get("eoc")
        own_seal = next(
            (
                seal
                for seal in seals
                if int(seal.get("source_shard", -1)) == self.shard_id
            ),
            None,
        )
        if (
            to_epoch != from_epoch + 1
            or not isinstance(own_seal, dict)
            or transition_hash != expected_transition_hash
            or record_count != 1
            or record_index != 0
            or ordered_version != start_global_version
            or not verify_lower_ordered_record_witness(
                leaf=transition_leaf,
                record_index=record_index,
                witness=record_witness,
                expected_root=ordered_records_root,
            )
            or lower_header_hash != expected_header
            or not validate_finality_certificate(
                finality_certificate,
                epoch=from_epoch,
                lower_round_index=lower_round_index,
                previous_lower_header_hash=previous_lower_header_hash,
                lower_header_hash=lower_header_hash,
                ordered_records_root=ordered_records_root,
                record_count=record_count,
                start_global_version=start_global_version,
                lower_proposer=lower_proposer,
            )
        ):
            self.metrics.record_proof_validation_failure()
            return

        current_epoch = int(epoch_control["current_epoch"])
        last_transition = epoch_control.get("last_transition")
        if current_epoch == to_epoch and epoch_control.get("sealed") is False:
            if (
                not isinstance(last_transition, dict)
                or int(last_transition.get("from_epoch", -1)) != from_epoch
                or int(last_transition.get("to_epoch", -1)) != to_epoch
                or last_transition.get("transition_hash") != transition_hash
                or last_transition.get("finality_certificate")
                != finality_certificate
                or last_transition.get("sealed_tip_hash")
                != own_seal.get("tip_hash")
                or last_transition.get("sealed_cutoff_height")
                != own_seal.get("cutoff_height")
                or last_transition.get("eoc_hash") != own_seal.get("eoc_hash")
            ):
                self.metrics.record_proof_validation_failure()
                return
            self.send_epoch_transition_ack(
                from_epoch=from_epoch,
                to_epoch=to_epoch,
                transition_hash=transition_hash,
                eoc_hash=str(own_seal["eoc_hash"]),
            )
            return

        if (
            from_epoch != current_epoch
            or epoch_control.get("phase") != "SEALED"
            or epoch_control.get("sealed") is not True
            or not isinstance(own_eoc, dict)
            or not eoc_record_is_valid(
                own_eoc,
                expected_epoch=from_epoch,
                expected_source_shard=self.shard_id,
            )
            or own_seal.get("eoc_hash") != own_eoc.get("eoc_hash")
            or own_seal.get("tip_hash") != own_eoc.get("tip_hash")
            or own_seal.get("cutoff_height") != own_eoc.get("cutoff_height")
            or own_eoc.get("tip_hash")
            != self.state_store.certified_checkpoint_hash
        ):
            self.metrics.record_proof_validation_failure()
            return
        candidate_epoch_control = {
            "current_epoch": to_epoch,
            "phase": "ACTIVE",
            "freeze_cutoff_height": None,
            "sealed": False,
            "eoc": None,
            "last_transition": {
                "from_epoch": from_epoch,
                "to_epoch": to_epoch,
                "transition_hash": transition_hash,
                "finality_certificate": finality_certificate,
                "sealed_tip_hash": own_eoc["tip_hash"],
                "sealed_cutoff_height": own_eoc["cutoff_height"],
                "eoc_hash": own_eoc["eoc_hash"],
            },
        }
        candidate_outbox = {
            key: dict(value)
            for key, value in self.state_store.outbox_records.items()
            if key != own_eoc["eoc_hash"]
        }
        self.state_store.commit_epoch_control(
            candidate_epoch_control,
            candidate_outbox,
        )
        self.send_epoch_transition_ack(
            from_epoch=from_epoch,
            to_epoch=to_epoch,
            transition_hash=transition_hash,
            eoc_hash=str(own_eoc["eoc_hash"]),
        )

    def handle_claim_intent(self, message: dict[str, Any]) -> None:
        tx = message.get("tx")
        if (
            not isinstance(tx, TransactionRecord)
            or not tx.cross_shard
            or tx.dest_shard != self.shard_id
            or tx.source_shard == self.shard_id
        ):
            self.metrics.record_proof_validation_failure()
            return
        claim_key = tx.burn_output().claim_key
        self.pending_claim_intents[claim_key] = tx
        self.ensure_claim_retry(claim_key, self.sample_network_latency())

    def ensure_claim_retry(self, claim_key: ClaimKey, delay_sim_sec: float) -> None:
        """Maintain at most one live retry timer for an unresolved claim."""
        if claim_key in self.live_claim_retry_tokens:
            return
        token = self.next_action_id
        self.live_claim_retry_tokens[claim_key] = token
        action_id = self.schedule_action(
            delay_sim_sec,
            lambda key=claim_key, expected=token: self.fire_claim_retry(
                key,
                expected,
            ),
            action_kind="claim_retry",
        )
        if action_id != token:
            raise RuntimeError("Claim-retry action token is not deterministic.")

    def cancel_claim_retry(self, claim_key: ClaimKey) -> None:
        # Heap deletion is deliberately avoided.  The stale callback becomes a
        # no-op because its token no longer matches this map.
        self.live_claim_retry_tokens.pop(claim_key, None)

    def fire_claim_retry(self, claim_key: ClaimKey, token: int) -> None:
        if self.live_claim_retry_tokens.get(claim_key) != token:
            return
        del self.live_claim_retry_tokens[claim_key]
        self.send_claim_request(claim_key)

    def send_claim_request(self, claim_key: ClaimKey) -> None:
        tx = self.pending_claim_intents.get(claim_key)
        if tx is None or self.destination_ledger.is_consumed(claim_key):
            self.pending_claim_intents.pop(claim_key, None)
            self.cancel_claim_retry(claim_key)
            return
        retry_delay = max(self.case.T_l, self.case.mu_n * 4.0)
        if (
            type(tx.source_block_height) is not int
            or type(tx.source_tx_index) is not int
        ):
            # The signed locator is created only after the client-side record
            # has received its source proof-location stamp.
            self.ensure_claim_retry(claim_key, retry_delay)
            return
        try:
            locator = claim_request_locator_payload(
                source_shard=tx.source_shard,
                source_checkpoint_height=tx.source_block_height,
                source_tx_index=tx.source_tx_index,
                output_index=tx.output_index,
                claim_key=claim_key,
                destination_shard=self.shard_id,
            )
            request_id = build_claim_request_id(**locator)
            request_auth = build_mock_claim_request_auth(
                request_id=request_id,
                **locator,
            )
        except ValueError:
            self.ensure_claim_retry(claim_key, retry_delay)
            return
        self.issued_claim_requests[request_id] = dict(locator)
        self.shard_inboxes[tx.source_shard].put(
            {
                "kind": "claim_request",
                "request_id": request_id,
                "request_auth": request_auth,
                **locator,
            }
        )
        self.ensure_claim_retry(claim_key, retry_delay)

    def handle_claim_request(self, message: dict[str, Any]) -> None:
        self.handle_claim_requests([message])

    def claim_request_envelope_is_valid(self, message: dict[str, Any]) -> bool:
        try:
            request_id = str(message["request_id"])
            request_auth = str(message["request_auth"])
            locator = claim_request_locator_payload(
                source_shard=int(message["source_shard"]),
                source_checkpoint_height=int(message["source_checkpoint_height"]),
                source_tx_index=int(message["source_tx_index"]),
                output_index=int(message["output_index"]),
                claim_key=str(message["claim_key"]),
                destination_shard=int(message["destination_shard"]),
            )
            expected_request_id = build_claim_request_id(**locator)
            expected_auth = build_mock_claim_request_auth(
                request_id=expected_request_id,
                **locator,
            )
        except (KeyError, TypeError, ValueError):
            return False
        return (
            int(locator["source_shard"]) == self.shard_id
            and request_id == expected_request_id
            and request_auth == expected_auth
        )

    def handle_claim_requests(self, messages: list[dict[str, Any]]) -> None:
        persistence_before = self.state_store.persistence_call_count
        waiters_before = len(self.state_store.claim_request_waiters)
        if (
            not messages
            or len(messages) > PROOF_RECEIPT_BATCH_LIMIT
            or not all(self.claim_request_envelope_is_valid(item) for item in messages)
            or not self.state_store.record_claim_request_waiters(messages)
        ):
            self.metrics.record_proof_validation_failure()
            return
        if self.state_store.persistence_call_count > persistence_before:
            self.claim_request_batch_commit_count += 1
            self.claim_request_batch_item_count += len(messages)
            self.claim_request_waiter_transition_count += (
                len(self.state_store.claim_request_waiters) - waiters_before
            )
        for message in messages:
            self.serve_claim_request(message)

    def serve_claim_request(self, message: dict[str, Any]) -> None:
        """Answer one durable pull only after its proof bundle is committed."""
        request_id = str(message["request_id"])
        source_shard = int(message["source_shard"])
        source_checkpoint_height = int(message["source_checkpoint_height"])
        source_tx_index = int(message["source_tx_index"])
        output_index = int(message["output_index"])
        claim_key = str(message["claim_key"])
        destination_shard = int(message["destination_shard"])
        proof_record = self.state_store.source_proof_records.get(claim_key)
        if (
            proof_record is None
            or proof_record.get("proof_status")
            not in {OUTPUT_LOWER_FINALIZED, OUTPUT_CLAIMED}
            or not isinstance(proof_record.get("transaction"), dict)
            or not isinstance(proof_record.get("claim_proof"), dict)
        ):
            return
        provider_tx = transaction_from_payload(proof_record["transaction"])
        proof = claim_proof_from_payload(proof_record["claim_proof"])
        if (
            not transaction_matches_claim_proof(provider_tx, proof)
            or provider_tx.source_shard != source_shard
            or provider_tx.source_block_height != source_checkpoint_height
            or provider_tx.source_tx_index != source_tx_index
            or provider_tx.output_index != output_index
            or provider_tx.burn_output().claim_key != claim_key
            or not validate_claim_proof(
                proof,
                destination_shard,
                source_tx_index=source_tx_index,
            )
        ):
            self.metrics.record_proof_validation_failure()
            return
        response_auth = build_mock_proof_response_auth(
            request_id=request_id,
            proof=proof,
        )
        if request_id in self.served_claim_requests:
            return
        self.served_claim_requests.add(request_id)
        self.metrics.record_proof_message_pair()
        self.schedule_action(
            self.sample_network_latency(),
            lambda: self.shard_inboxes[destination_shard].put(
                {
                    "kind": "proof_response",
                    "request_id": request_id,
                    "proof": proof,
                    "response_auth": response_auth,
                }
            ),
            action_kind="proof_response_delivery",
        )

    def serve_ready_claim_request_waiters(
        self,
        claim_keys: set[ClaimKey] | None = None,
    ) -> None:
        for waiter in self.state_store.finalized_claim_request_waiters(claim_keys):
            self.serve_claim_request(waiter)

    def send_destination_receipt(
        self,
        proof: ClaimProof,
        request_id: str | None,
    ) -> None:
        if request_id is None:
            return
        receipt = self.destination_ledger.consumed_receipts.get(proof.claim_key)
        if receipt is None:
            return
        destination_block_height = int(receipt["destination_block_height"])
        destination_block_hash = str(receipt["destination_block_hash"])
        receipt_commitment = build_destination_receipt_commitment(
            request_id=request_id,
            claim_key=proof.claim_key,
            destination_shard=self.shard_id,
            destination_block_height=destination_block_height,
            destination_block_hash=destination_block_hash,
        )
        self.shard_inboxes[proof.source_shard].put(
            {
                "kind": "proof_receipt",
                "request_id": request_id,
                "claim_key": proof.claim_key,
                "destination_shard": self.shard_id,
                "destination_block_height": destination_block_height,
                "destination_block_hash": destination_block_hash,
                "receipt_commitment": receipt_commitment,
            }
        )

    def handle_proof_receipt(self, message: dict[str, Any]) -> None:
        self.handle_proof_receipts([message])

    def handle_proof_receipts(self, messages: list[dict[str, Any]]) -> None:
        if not messages or len(messages) > PROOF_RECEIPT_BATCH_LIMIT:
            raise ValueError("Proof-receipt batch is outside the configured bound.")
        receipts: list[dict[str, Any]] = []
        try:
            for message in messages:
                receipts.append(
                    {
                        "request_id": str(message["request_id"]),
                        "claim_key": str(message["claim_key"]),
                        "destination_shard": int(message["destination_shard"]),
                        "destination_block_height": int(
                            message["destination_block_height"]
                        ),
                        "destination_block_hash": str(
                            message["destination_block_hash"]
                        ),
                        "receipt_commitment": str(message["receipt_commitment"]),
                    }
                )
        except (KeyError, TypeError, ValueError):
            self.metrics.record_proof_validation_failure()
            return
        persistence_before = self.state_store.persistence_call_count
        claimed_before = sum(
            record.get("proof_status") == OUTPUT_CLAIMED
            for record in self.state_store.source_proof_records.values()
        )
        accepted = self.state_store.record_destination_receipts(receipts)
        if not accepted:
            self.metrics.record_proof_validation_failure()
            return
        persistence_after = self.state_store.persistence_call_count
        if persistence_after > persistence_before:
            self.proof_receipt_batch_commit_count += 1
            self.proof_receipt_batch_item_count += len(messages)
            self.proof_receipt_transition_count += (
                sum(
                    record.get("proof_status") == OUTPUT_CLAIMED
                    for record in self.state_store.source_proof_records.values()
                )
                - claimed_before
            )

    def handle_ordered_burn_block(self, message: dict[str, Any]) -> None:
        try:
            ordered_version = int(message["ordered_version"])
            ordered_at_wall = float(message["ordered_at_wall"])
            block_hash = str(message["block_hash"])
            burn_output_root = str(message["burn_output_root"])
            epoch = int(message["epoch"])
            source_shard = int(message["source_shard"])
            source_block_height = int(message["block_height"])
            previous_checkpoint = str(
                message["previous_certified_checkpoint_hash"]
            )
            checkpoint_hash = str(message["certified_checkpoint_hash"])
            lower_round_index = int(message["lower_round_index"])
            previous_lower_header_hash = str(
                message["previous_lower_header_hash"]
            )
            lower_header_hash = str(message["lower_header_hash"])
            ordered_records_root = str(message["ordered_records_root"])
            record_count = int(message["record_count"])
            record_index = int(message["record_index"])
            record_witness = hash_witness_from_payload(
                message["record_witness"],
                expected_depth=LOWER_SOURCE_RECORD_TREE_DEPTH,
            )
            start_global_version = int(message["start_global_version"])
            lower_proposer = str(message["lower_proposer"])
            finality_certificate = message["finality_certificate"]
            burn_witnesses: dict[str, dict[str, Any]] = dict(
                message["burn_witnesses"]
            )
            burn_txs: list[TransactionRecord] = list(message["burn_txs"])
            source_publication_id = str(message["source_publication_id"])
        except (KeyError, TypeError, ValueError):
            self.metrics.record_proof_validation_failure()
            return

        if (
            source_shard != self.shard_id
            or epoch <= 0
            or not burn_digest_context_is_valid(message)
            or not ordered_burn_lower_context_is_valid(message)
            or source_publication_id
            != build_shard_publication_id(
                source_shard,
                source_block_height,
                block_hash,
            )
        ):
            self.metrics.record_proof_validation_failure()
            return

        finalized_records = {
            key: dict(value) for key, value in self.state_store.source_proof_records.items()
        }
        candidate_outbox = {
            key: dict(value) for key, value in self.state_store.outbox_records.items()
        }
        source_outbox_record = candidate_outbox.get(source_publication_id)
        if source_outbox_record is None:
            # An exact ordered-message replay after the atomic outbox transition
            # is harmless.  The finalized proof bundle (or later destination
            # receipt observation) is already durable and remains pull-servable.
            if all(
                (
                    record := finalized_records.get(tx.burn_output().claim_key)
                )
                is not None
                and record.get("proof_status")
                in {OUTPUT_LOWER_FINALIZED, OUTPUT_CLAIMED}
                and record.get("certified_checkpoint_hash") == checkpoint_hash
                for tx in burn_txs
            ):
                return
            self.metrics.record_proof_validation_failure()
            return
        durable_digest = source_outbox_record.get("digest")
        context_fields = (
            "epoch",
            "source_shard",
            "block_height",
            "previous_certified_checkpoint_hash",
            "certified_checkpoint_hash",
            "block_hash",
            "burn_output_root",
            "source_certificate",
        )
        if (
            source_outbox_record.get("kind") != "shard_block"
            or not burn_digest_context_is_valid(durable_digest)
            or any(durable_digest.get(field) != message.get(field) for field in context_fields)
            or [
                (
                    transaction_from_payload(payload).burn_output().claim_key,
                    transaction_from_payload(payload).source_tx_index,
                )
                for payload in durable_digest["burn_txs"]
            ]
            != [
                (tx.burn_output().claim_key, tx.source_tx_index)
                for tx in burn_txs
            ]
        ):
            self.metrics.record_proof_validation_failure()
            return
        candidate_outbox.pop(source_publication_id)

        for tx in burn_txs:
            output = tx.burn_output()
            witness_key = DestinationLedger.encode_claim_key(output.claim_key)
            witness = burn_witnesses.get(witness_key)
            retained_record = finalized_records.get(witness_key)
            if (
                witness is None
                or retained_record is None
                or retained_record.get("proof_status") != OUTPUT_SOURCE_CERTIFIED
                or retained_record.get("epoch") != epoch
                or retained_record.get("source_block_height") != source_block_height
                or retained_record.get("source_block_hash") != block_hash
                or retained_record.get("previous_certified_checkpoint_hash")
                != previous_checkpoint
                or retained_record.get("certified_checkpoint_hash") != checkpoint_hash
                or retained_record.get("burn_output_root") != burn_output_root
                or retained_record.get("source_tx_index") != tx.source_tx_index
            ):
                self.metrics.record_proof_validation_failure()
                return
            try:
                merkle_witness = hash_witness_from_payload(
                    witness["path"],
                    expected_depth=SOURCE_OUTPUT_TREE_DEPTH,
                )
            except (KeyError, TypeError, ValueError):
                self.metrics.record_proof_validation_failure()
                return
            proof = create_claim_proof(
                epoch=epoch,
                output=output,
                source_block_height=source_block_height,
                previous_certified_checkpoint_hash=previous_checkpoint,
                block_hash=block_hash,
                burn_output_root=burn_output_root,
                source_certificate=message["source_certificate"],
                merkle_witness=merkle_witness,
                ordered_version=ordered_version,
                lower_round_index=lower_round_index,
                previous_lower_header_hash=previous_lower_header_hash,
                lower_header_hash=lower_header_hash,
                lower_ordered_records_root=ordered_records_root,
                lower_record_count=record_count,
                lower_record_index=record_index,
                lower_record_witness=record_witness,
                lower_start_global_version=start_global_version,
                lower_proposer=lower_proposer,
                finality_certificate=finality_certificate,
            )
            if not validate_claim_proof(
                proof,
                proof.dest_shard,
                source_tx_index=int(tx.source_tx_index),
            ):
                self.metrics.record_proof_validation_failure()
                return
            tx.ordered_wall = ordered_at_wall
            tx.ordered_version = ordered_version
            tx.claim_key = output.claim_key
            finalized_records[witness_key] = {
                **retained_record,
                "proof_status": OUTPUT_LOWER_FINALIZED,
                "destination_receipt_verified": False,
                "epoch": epoch,
                "previous_certified_checkpoint_hash": previous_checkpoint,
                "certified_checkpoint_hash": checkpoint_hash,
                "ordered_version": ordered_version,
                "lower_round_index": lower_round_index,
                "previous_lower_header_hash": previous_lower_header_hash,
                "lower_header_hash": lower_header_hash,
                "ordered_records_root": ordered_records_root,
                "record_count": record_count,
                "record_index": record_index,
                "record_witness": list(record_witness),
                "start_global_version": start_global_version,
                "lower_proposer": lower_proposer,
                "finality_certificate": finality_certificate,
                "proof_material_commitment": build_proof_material_commitment(proof),
                "destination_shard": proof.dest_shard,
                "transaction": transaction_to_payload(tx),
                "claim_proof": claim_proof_to_payload(proof),
            }

        if burn_txs:
            self.state_store.commit_source_proof_records(
                finalized_records,
                candidate_outbox,
            )
            self.serve_ready_claim_request_waiters(
                {tx.burn_output().claim_key for tx in burn_txs}
            )

    def handle_proof(self, message: dict[str, Any]) -> None:
        proof = message.get("proof")
        request_id_value = message.get("request_id")
        response_auth = message.get("response_auth")
        request_id = str(request_id_value) if request_id_value is not None else None
        request_context = (
            self.issued_claim_requests.get(request_id)
            if request_id is not None
            else None
        )
        if (
            not isinstance(proof, ClaimProof)
            or not isinstance(request_context, dict)
            or not isinstance(response_auth, str)
            or request_context.get("source_shard") != proof.source_shard
            or request_context.get("source_checkpoint_height")
            != proof.source_block_height
            or request_context.get("output_index") != proof.output_index
            or request_context.get("claim_key") != proof.claim_key
            or request_context.get("destination_shard") != self.shard_id
            or response_auth
            != build_mock_proof_response_auth(
                request_id=request_id,
                proof=proof,
            )
            or not validate_claim_proof(
                proof,
                self.shard_id,
                source_tx_index=request_context.get("source_tx_index"),
            )
        ):
            self.metrics.record_proof_validation_failure()
            return
        self.cancel_claim_retry(proof.claim_key)
        if self.destination_ledger.is_consumed(proof.claim_key):
            self.metrics.record_duplicate_claim()
            self.send_destination_receipt(proof, request_id)
            self.pending_claim_intents.pop(proof.claim_key, None)
            return
        tx = self.pending_claim_intents.get(proof.claim_key)
        if (
            not isinstance(tx, TransactionRecord)
            or not transaction_matches_claim_proof(tx, proof)
            or tx.source_block_height != proof.source_block_height
            or tx.source_tx_index != request_context["source_tx_index"]
        ):
            self.metrics.record_proof_validation_failure()
            return

        def accept_verified_proof(
            tx: TransactionRecord = tx,
            proof: ClaimProof = proof,
            request_id: str | None = request_id,
            source_tx_index: int = request_context["source_tx_index"],
        ) -> None:
            claim_key = proof.claim_key
            if self.destination_ledger.is_consumed(claim_key):
                self.metrics.record_duplicate_claim()
                self.send_destination_receipt(proof, request_id)
                return
            if claim_key in self.reserved_claims:
                self.metrics.record_duplicate_claim()
                return
            verified_wall = time.monotonic()
            tx.claim_key = claim_key
            tx.proof_verified_wall = verified_wall
            pending = PendingClaim(
                proof=proof,
                tx=tx,
                source_tx_index=source_tx_index,
                verified_wall=verified_wall,
                claim_request_id=request_id,
            )
            self.reserved_claims[claim_key] = pending
            self.pending_claims.append(pending)

        self.schedule_action(
            self.case.proof_verify_sec,
            accept_verified_proof,
            action_kind="proof_verification",
        )

    def _after_atomic_state_commit(self) -> None:
        """Crash-injection boundary after state exposure and before publication."""

    def _after_source_certification_commit(self) -> None:
        """Crash-injection boundary after durable SC and before lower publication."""

    def produce_block(self) -> None:
        candidate_block_height = self.block_height + 1
        now_wall = time.monotonic()
        round_index = int(self.now_sim() // self.case.T_l) + 1
        miner_id = self.miner_ids[self.miner_rng.randrange(len(self.miner_ids))]
        current_state_root = self.last_state_root
        previous_certified_checkpoint_hash = (
            self.state_store.certified_checkpoint_hash
        )
        source_epoch = int(self.state_store.epoch_control["current_epoch"])
        source_epoch_frozen = (
            self.state_store.epoch_control.get("phase") != "ACTIVE"
        )

        available_capacity = self.case.block_tx_capacity
        claims_to_include: list[PendingClaim] = []
        while available_capacity > 0 and self.pending_claims:
            pending = self.pending_claims.popleft()
            if self.destination_ledger.is_consumed(pending.proof.claim_key):
                self.reserved_claims.pop(pending.proof.claim_key, None)
                self.metrics.record_duplicate_claim()
                continue
            claims_to_include.append(pending)
            available_capacity -= 1

        client_txs_to_include: list[TransactionRecord] = []
        while available_capacity > 0 and self.pending_txs:
            client_txs_to_include.append(self.pending_txs.popleft())
            available_capacity -= 1
        if self.case.protocol == "sharder" and source_epoch_frozen:
            deferred_cross_shard = [
                tx for tx in client_txs_to_include if tx.cross_shard
            ]
            client_txs_to_include = [
                tx for tx in client_txs_to_include if not tx.cross_shard
            ]
            for tx in reversed(deferred_cross_shard):
                self.pending_txs.appendleft(tx)

        burn_candidates: list[TransactionRecord] = []
        twpc_txs: list[TransactionRecord] = []
        intra_txs: list[TransactionRecord] = []
        for source_tx_index, tx in enumerate(client_txs_to_include):
            tx.source_tx_index = source_tx_index
            if tx.cross_shard:
                if self.case.protocol == "baseline":
                    twpc_txs.append(tx)
                else:
                    burn_candidates.append(tx)
            else:
                intra_txs.append(tx)

        burn_txs, rejected_burns = self.source_ledger.validate_burns(burn_candidates)

        burn_outputs = [tx.burn_output() for tx in burn_txs]
        burn_leaves = [
            burn_output_leaf_commitment(output)
            for output, tx in zip(burn_outputs, burn_txs)
        ]
        positioned_burn_leaves = {
            source_output_leaf_slot(int(tx.source_tx_index), output.output_index): leaf
            for output, tx, leaf in zip(burn_outputs, burn_txs, burn_leaves)
        }
        burn_output_root, burn_tree_levels = build_sparse_source_output_tree(
            positioned_burn_leaves
        )
        burn_witnesses: dict[str, dict[str, Any]] = {}
        for tx, output in zip(burn_txs, burn_outputs):
            leaf_position = source_output_leaf_slot(
                int(tx.source_tx_index),
                output.output_index,
            )
            burn_witnesses[DestinationLedger.encode_claim_key(output.claim_key)] = {
                "path": list(
                    build_sparse_source_output_witness(
                        burn_tree_levels,
                        leaf_position,
                    )
                ),
            }

        item_labels = [
            f"claim:{pending.proof.output.commitment()}"
            for pending in claims_to_include
        ]
        item_labels.extend(f"burn:{leaf}" for leaf in burn_leaves)
        item_labels.extend(
            f"rejected-burn:{tx.tx_id}:{reason}" for tx, reason in rejected_burns
        )
        item_labels.extend(f"2pc:{tx.tx_id}" for tx in twpc_txs)
        item_labels.extend(f"intra:{tx.tx_id}" for tx in intra_txs)
        block_hash = stable_hash_hex(
            f"{self.shard_id}|{candidate_block_height}|{miner_id}|{current_state_root}|"
            f"{burn_output_root}|{'/'.join(item_labels) if item_labels else 'empty'}"
        )
        candidate_message = {
            "kind": "candidate",
            "round_index": round_index,
            "miner_id": miner_id,
            "block_hash": block_hash,
            "vrf_score": vrf_score(self.case.seed, round_index, miner_id, block_hash),
            "announced_at_wall": now_wall,
            "source_shard": self.shard_id,
        }

        (
            committed_claims,
            duplicate_claims,
            candidate_destination_balances,
            candidate_destination_receipts,
        ) = self.destination_ledger.prepare_claims(
            claims_to_include,
            destination_block_height=candidate_block_height,
            destination_block_hash=block_hash,
        )
        (
            prepared_burns,
            changed_burn_rejections,
            candidate_source_accounts,
            candidate_source_receipts,
        ) = self.source_ledger.prepare_burns(
            burn_txs,
            source_block_height=candidate_block_height,
            source_block_hash=block_hash,
        )
        if changed_burn_rejections or len(prepared_burns) != len(burn_txs):
            raise RuntimeError("Source burn candidate changed before atomic block commit.")
        candidate_source_proof_records = {
            key: dict(value)
            for key, value in self.state_store.source_proof_records.items()
        }
        for tx in burn_txs:
            output = tx.burn_output()
            claim_key = DestinationLedger.encode_claim_key(output.claim_key)
            witness = burn_witnesses[claim_key]
            candidate_source_proof_records[claim_key] = {
                "claim_key": claim_key,
                "proof_status": OUTPUT_TENTATIVE,
                "epoch": source_epoch,
                "destination_receipt_verified": False,
                "source_block_height": candidate_block_height,
                "source_block_hash": block_hash,
                "previous_certified_checkpoint_hash": (
                    previous_certified_checkpoint_hash
                ),
                "source_tx_index": int(tx.source_tx_index),
                "burn_output_root": burn_output_root,
                "merkle_witness": list(witness["path"]),
            }

        if item_labels:
            destination_candidate_commitment = (
                self.destination_ledger.commitment_for_state(
                    candidate_destination_balances,
                    candidate_destination_receipts,
                )
            )
            source_candidate_commitment = self.source_ledger.commitment_for_state(
                candidate_source_accounts,
                candidate_source_receipts,
            )
            new_state_root = stable_hash_hex(
                f"{current_state_root}|{block_hash}|"
                f"{destination_candidate_commitment}|{source_candidate_commitment}"
            )
            certified_checkpoint_hash = previous_certified_checkpoint_hash
            if burn_txs:
                certified_checkpoint_hash = build_certified_checkpoint_hash(
                    epoch=source_epoch,
                    source_shard=self.shard_id,
                    source_block_height=candidate_block_height,
                    previous_certified_checkpoint_hash=(
                        previous_certified_checkpoint_hash
                    ),
                    block_hash=block_hash,
                    # The canonical source core carries exactly this one
                    # proof root. ``new_state_root`` is local implementation
                    # state persisted separately in the atomic shard document.
                    burn_output_root=burn_output_root,
                )
                for tx in burn_txs:
                    claim_key = tx.burn_output().claim_key
                    candidate_source_proof_records[claim_key].update(
                        {
                            "certified_checkpoint_hash": certified_checkpoint_hash,
                        }
                    )
            publication_id = build_shard_publication_id(
                self.shard_id,
                candidate_block_height,
                block_hash,
            )
            digest_payload: dict[str, Any] | None = None
            if burn_txs:
                durable_burn_payloads: list[dict[str, Any]] = []
                for tx in burn_txs:
                    tx_payload = transaction_to_payload(tx)
                    tx_payload.update(
                        {
                            "burn_included_wall": now_wall,
                            "source_block_height": candidate_block_height,
                            "source_previous_certified_checkpoint_hash": (
                                previous_certified_checkpoint_hash
                            ),
                            "source_block_hash": block_hash,
                            "source_output_root": burn_output_root,
                        }
                    )
                    durable_burn_payloads.append(tx_payload)
                digest_payload = {
                    "epoch": source_epoch,
                    "source_shard": self.shard_id,
                    "block_height": candidate_block_height,
                    "previous_certified_checkpoint_hash": (
                        previous_certified_checkpoint_hash
                    ),
                    "certified_checkpoint_hash": certified_checkpoint_hash,
                    "block_hash": block_hash,
                    "burn_output_root": burn_output_root,
                    "burn_witnesses": burn_witnesses,
                    "burn_txs": durable_burn_payloads,
                    "submitted_at_wall": now_wall,
                }
            block_outbox_record = {
                "publication_id": publication_id,
                "kind": (
                    "source_certification" if burn_txs else "shard_block"
                ),
                "source_shard": self.shard_id,
                "block_height": candidate_block_height,
                "block_hash": block_hash,
                "candidate": candidate_message,
                "digest": digest_payload,
            }
            candidate_outbox_records = {
                key: dict(value)
                for key, value in self.state_store.outbox_records.items()
            }
            candidate_outbox_records[publication_id] = block_outbox_record
            try:
                self.state_store.commit_candidate(
                    destination_balances=candidate_destination_balances,
                    destination_receipts=candidate_destination_receipts,
                    source_accounts=candidate_source_accounts,
                    source_burn_receipts=candidate_source_receipts,
                    source_proof_records=candidate_source_proof_records,
                    outbox_records=candidate_outbox_records,
                    certified_checkpoint_hash=(
                        previous_certified_checkpoint_hash
                    ),
                    block_height=candidate_block_height,
                    block_hash=block_hash,
                    state_root=new_state_root,
                )
                # The complete state document is durable before any component is
                # exposed to later protocol actions or outbound block messages.
                self.destination_ledger.install_candidate(
                    self.state_store.destination_balances,
                    self.state_store.destination_receipts,
                )
                self.source_ledger.install_candidate(
                    self.state_store.source_accounts,
                    self.state_store.source_burn_receipts,
                )
                self.last_state_root = new_state_root
                self.block_height = candidate_block_height
                self._after_atomic_state_commit()
            except Exception:
                for pending in reversed(claims_to_include):
                    self.pending_claims.appendleft(pending)
                for tx in reversed(client_txs_to_include):
                    self.pending_txs.appendleft(tx)
                raise
            if burn_txs:
                block_outbox_record = self.state_store.certify_source_publication(
                    publication_id
                )
                self._after_source_certification_commit()
        else:
            new_state_root = current_state_root
            self.block_height = candidate_block_height
        self.metrics.record_source_burn_validation_failures(len(rejected_burns))

        for pending in committed_claims:
            self.reserved_claims.pop(pending.proof.claim_key, None)
        for pending in duplicate_claims:
            self.reserved_claims.pop(pending.proof.claim_key, None)
            self.metrics.record_duplicate_claim()

        if item_labels:
            self.publish_outbox_record(block_outbox_record)
        else:
            self.lower_chain_inbox.put(candidate_message)
            self.metrics.record_candidate_announcement()

        self.metrics.record_block_batch_size(len(item_labels))

        # Transaction completion is the point after the atomic state commit and
        # outbound publication work, not the stale block-start timestamp.  This
        # preserves the half-open drain boundary even when fsync/crypto crosses D.
        transaction_completion_wall = time.monotonic()

        for pending in committed_claims:
            claim_tx = pending.tx
            claim_tx.claim_included_wall = transaction_completion_wall
            self.metrics.mark_cross_completed(claim_tx, transaction_completion_wall)
            self.send_destination_receipt(
                pending.proof,
                pending.claim_request_id,
            )
            self.pending_claim_intents.pop(pending.proof.claim_key, None)

        for tx in burn_txs:
            tx.burn_included_wall = now_wall
            tx.source_block_height = self.block_height
            tx.source_previous_certified_checkpoint_hash = (
                previous_certified_checkpoint_hash
            )
            tx.source_block_hash = block_hash
            tx.source_output_root = burn_output_root

        for tx in intra_txs:
            tx.claim_included_wall = transaction_completion_wall
            self.metrics.mark_intra_completed(tx, transaction_completion_wall)

        for tx in twpc_txs:
            self.initiate_2pc(tx)

        self.metrics.record_shard_queue_sample(
            mempool_len=len(self.pending_txs),
            claim_queue_len=len(self.pending_claims),
        )
        block_completed_wall = time.monotonic()
        if (
            candidate_block_height <= self.interior_block_deadline_count
            and block_completed_wall >= self.horizon_wall
        ):
            # This includes both explicit closure work and a block that began
            # before D but physically completed at/after D.
            self.stop_catchup_block_count += 1


class PrototypeHarness:
    def __init__(
        self,
        case: RunCase,
        state_directory: Path | None = None,
    ):
        self.case = case
        self.start_wall = time.monotonic()
        self.metrics = MetricsCollector(case)
        self.lower_chain_inbox: queue.Queue = queue.Queue()
        self.shard_inboxes: dict[int, BoundedPriorityInbox] = {
            shard_id: BoundedPriorityInbox() for shard_id in range(case.N)
        }
        self.lower_chain = LowerChainNode(
            case=case,
            inbox=self.lower_chain_inbox,
            shard_inboxes=self.shard_inboxes,
            metrics=self.metrics,
            start_wall=self.start_wall,
            durable_state_path=(
                state_directory / "lower-chain-state.json"
                if state_directory is not None
                else None
            ),
        )
        self.shards = [
            ShardNode(
                shard_id=shard_id,
                case=case,
                inbox=self.shard_inboxes[shard_id],
                lower_chain_inbox=self.lower_chain_inbox,
                shard_inboxes=self.shard_inboxes,
                metrics=self.metrics,
                start_wall=self.start_wall,
                shard_state_path=(
                    state_directory / f"atomic-shard-{shard_id}.json"
                    if state_directory is not None
                    else None
                ),
            )
            for shard_id in range(case.N)
        ]
        self.generator = TxGeneratorThread(
            case=case,
            shard_inboxes=self.shard_inboxes,
            metrics=self.metrics,
            start_wall=self.start_wall,
        )

    def state_snapshot(self) -> dict[str, Any]:
        """Count in-memory protocol state after all case threads have stopped."""
        lower_persistent_storage_bytes = self.lower_chain.persistent_storage_bytes
        shard_persistent_storage_bytes = sum(
            shard.state_store.persistent_storage_bytes for shard in self.shards
        )
        shard_heights = [shard.block_height for shard in self.shards]
        block_schedule = shard_block_schedule_snapshot(
            self.case,
            shard_heights,
            [shard.stop_catchup_block_count for shard in self.shards],
        )
        inbox_pending_by_kind = {kind: 0 for kind in INBOX_MESSAGE_KINDS}
        with self.lower_chain_inbox.mutex:
            lower_messages = list(self.lower_chain_inbox.queue)
        for message in lower_messages:
            kind = (
                str(message.get("kind", "other"))
                if isinstance(message, dict)
                else "other"
            )
            inbox_pending_by_kind[kind if kind in inbox_pending_by_kind else "other"] += 1
        for inbox in self.shard_inboxes.values():
            for kind, count in inbox.kind_counts().items():
                inbox_pending_by_kind[kind] += count
        for shard in self.shards:
            for kind, pending in shard.pending_durable_control_messages.items():
                inbox_pending_by_kind[kind] += len(pending)

        scheduled_pending_by_kind = {kind: 0 for kind in SCHEDULED_ACTION_KINDS}
        scheduled_created_by_kind = {kind: 0 for kind in SCHEDULED_ACTION_KINDS}
        scheduled_executed_by_kind = {kind: 0 for kind in SCHEDULED_ACTION_KINDS}
        inbox_handled_by_kind = {kind: 0 for kind in INBOX_MESSAGE_KINDS}
        for shard in self.shards:
            for _deadline, _action_id, action_kind, _action in shard.scheduled_actions:
                scheduled_pending_by_kind[action_kind] += 1
            for kind in SCHEDULED_ACTION_KINDS:
                scheduled_created_by_kind[kind] += (
                    shard.scheduled_action_created_counts[kind]
                )
                scheduled_executed_by_kind[kind] += (
                    shard.scheduled_action_executed_counts[kind]
                )
            for kind in INBOX_MESSAGE_KINDS:
                inbox_handled_by_kind[kind] += shard.inbox_handled_counts[kind]
        snapshot = {
            "persistent_storage_bytes": (
                lower_persistent_storage_bytes + shard_persistent_storage_bytes
            ),
            "lower_persistent_storage_bytes": lower_persistent_storage_bytes,
            "shard_persistent_storage_bytes": shard_persistent_storage_bytes,
            "source_persistent_storage_bytes": sum(
                shard.state_store.source_persistent_storage_bytes
                for shard in self.shards
            ),
            "destination_persistent_storage_bytes": sum(
                shard.state_store.destination_persistent_storage_bytes
                for shard in self.shards
            ),
            "state_claim_keys_count": sum(len(shard.claimed_keys) for shard in self.shards),
            "durable_consumed_claims": sum(
                len(shard.destination_ledger.consumed_receipts)
                for shard in self.shards
            ),
            "state_pending_tx_count": sum(len(shard.pending_txs) for shard in self.shards),
            "state_pending_claim_count": sum(
                len(shard.pending_claims) for shard in self.shards
            ),
            "state_reserved_claim_count": sum(
                len(shard.reserved_claims) for shard in self.shards
            ),
            "state_destination_balance_account_count": sum(
                len(shard.destination_ledger.balances) for shard in self.shards
            ),
            "state_destination_total_credited": sum(
                shard.destination_ledger.total_credited for shard in self.shards
            ),
            "state_source_account_count": sum(
                len(shard.source_ledger.accounts) for shard in self.shards
            ),
            "state_source_total_balance": sum(
                shard.source_ledger.total_balance for shard in self.shards
            ),
            "state_source_burn_output_count": sum(
                len(shard.source_ledger.burn_receipts) for shard in self.shards
            ),
            "retained_source_outputs": sum(
                len(shard.source_ledger.burn_receipts) for shard in self.shards
            ),
            "state_scheduled_action_count": sum(
                len(shard.scheduled_actions) for shard in self.shards
            ),
            "state_live_claim_retry_timer_count": sum(
                len(shard.live_claim_retry_tokens) for shard in self.shards
            ),
            "state_claim_request_waiter_count": sum(
                len(shard.state_store.claim_request_waiters) for shard in self.shards
            ),
            "state_proof_receipt_batch_commit_count": sum(
                shard.proof_receipt_batch_commit_count for shard in self.shards
            ),
            "state_proof_receipt_batch_item_count": sum(
                shard.proof_receipt_batch_item_count for shard in self.shards
            ),
            "state_proof_receipt_transition_count": sum(
                shard.proof_receipt_transition_count for shard in self.shards
            ),
            "state_claim_request_batch_commit_count": sum(
                shard.claim_request_batch_commit_count for shard in self.shards
            ),
            "state_claim_request_batch_item_count": sum(
                shard.claim_request_batch_item_count for shard in self.shards
            ),
            "state_claim_request_waiter_transition_count": sum(
                shard.claim_request_waiter_transition_count for shard in self.shards
            ),
            "state_shard_persistence_call_count": sum(
                shard.state_store.persistence_call_count for shard in self.shards
            ),
            "state_shard_persistence_bytes_written": sum(
                shard.state_store.persistence_bytes_written for shard in self.shards
            ),
            "state_shard_persistence_fsync_wall_sec": sum(
                shard.state_store.persistence_fsync_wall_sec for shard in self.shards
            ),
            "state_pending_digest_count": len(self.lower_chain.pending_digests),
            "state_candidate_pool_count": len(self.lower_chain.candidate_pool),
            "state_inbox_message_count": sum(inbox_pending_by_kind.values()),
            "state_latest_state_roots_count": len(self.shards),
            "state_total_shard_block_height": sum(shard_heights),
            "state_lower_chain_next_version": self.lower_chain.next_version,
        }
        for kind in INBOX_MESSAGE_KINDS:
            snapshot[f"state_inbox_pending_{kind}_count"] = inbox_pending_by_kind[kind]
            snapshot[f"state_inbox_handled_{kind}_count"] = inbox_handled_by_kind[kind]
        for kind in SCHEDULED_ACTION_KINDS:
            snapshot[f"state_scheduled_pending_{kind}_count"] = (
                scheduled_pending_by_kind[kind]
            )
            snapshot[f"state_scheduled_created_{kind}_count"] = (
                scheduled_created_by_kind[kind]
            )
            snapshot[f"state_scheduled_executed_{kind}_count"] = (
                scheduled_executed_by_kind[kind]
            )
        snapshot.update(block_schedule)
        return snapshot

    def run(self) -> dict[str, Any]:
        threads: list[ManagedThread] = [self.lower_chain, *self.shards, self.generator]
        started_threads: list[ManagedThread] = []
        horizon_elapsed = False
        try:
            for thread in threads:
                thread.start()
                started_threads.append(thread)

            total_runtime_real = (
                self.case.warmup_sec + self.case.measure_sec + self.case.drain_sec
            ) * self.case.time_scale
            hard_stop = self.start_wall + total_runtime_real

            while True:
                remaining = hard_stop - time.monotonic()
                if remaining <= 0.0:
                    horizon_elapsed = True
                    break
                if any(thread.failure is not None for thread in started_threads):
                    break
                time.sleep(min(0.100, remaining))
        finally:
            # Stop every producer/consumer before waiting for any one worker.
            # Queue wakeups make idle nodes notice the request immediately; a
            # node already inside a synchronous state transition is allowed to
            # finish its atomic replace before leaving its loop.  Joining every
            # started worker without an early timeout is what makes it safe for
            # run_case() to release its TemporaryDirectory afterward.
            for thread in started_threads:
                if horizon_elapsed and isinstance(thread, ShardNode):
                    thread.request_horizon_stop()
                else:
                    thread.request_stop()
            shutdown_wakeup_token = object()
            for shard_inbox in self.shard_inboxes.values():
                shard_inbox.put(
                    {
                        "kind": "shutdown",
                        "_harness_wakeup": shutdown_wakeup_token,
                    }
                )
            self.lower_chain_inbox.put(
                {
                    "kind": "shutdown",
                    "_harness_wakeup": shutdown_wakeup_token,
                }
            )
            for thread in started_threads:
                thread.join()

            # A worker can observe its stop event before dequeuing the wakeup.
            # Remove only this run's private sentinels so the state-inbox metric
            # continues to describe protocol backlog rather than shutdown I/O.
            for inbox in [self.lower_chain_inbox, *self.shard_inboxes.values()]:
                retained_messages: list[Any] = []
                while True:
                    try:
                        message = inbox.get_nowait()
                    except queue.Empty:
                        break
                    inbox.task_done()
                    if not (
                        isinstance(message, dict)
                        and message.get("_harness_wakeup") is shutdown_wakeup_token
                    ):
                        retained_messages.append(message)
                for message in retained_messages:
                    inbox.put(message)

        failures = [thread.failure for thread in threads if thread.failure is not None]
        if failures:
            joined_failures = "\n\n".join(failures)
            raise RuntimeError(f"Prototype case failed.\n{joined_failures}")

        runtime_wall_sec = time.monotonic() - self.start_wall
        summary = self.metrics.summarize(runtime_wall_sec=runtime_wall_sec)
        summary.update(self.state_snapshot())
        return summary


def ensure_output_dirs() -> None:
    RESULTS_PROTOTYPE_DIR.mkdir(parents=True, exist_ok=True)


def timestamp_now() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def parse_int_list(value: str) -> list[int]:
    return [int(item.strip()) for item in value.split(",") if item.strip()]


def parse_float_list(value: str) -> list[float]:
    return [float(item.strip()) for item in value.split(",") if item.strip()]


def parse_positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be a positive finite float") from exc
    if not math.isfinite(parsed) or parsed <= 0.0:
        raise argparse.ArgumentTypeError("value must be a positive finite float")
    return parsed


def time_scaling_metadata(time_scale: float) -> dict[str, Any]:
    if not math.isfinite(time_scale) or time_scale <= 0.0:
        raise ValueError("time_scale must be a positive finite value")
    return {
        "wall_seconds_per_simulated_second": time_scale,
        "nominal_simulated_seconds_per_wall_second": 1.0 / time_scale,
        "reproduction_cli_argument": f"--time-scale {time_scale!r}",
        "interpretation": (
            "nominal configured acceleration only; workload-arrival fidelity, scheduled "
            "round count, and end-of-run backlog must be checked before interpreting a run"
        ),
    }


def build_cases(params: PrototypeParams) -> list[RunCase]:
    cases = [
        RunCase(
            experiment_suite=params.experiment_suite,
            system=protocol,
            protocol=protocol,
            N=N,
            lambda_tx_per_sec=lam,
            rho=rho,
            seed=seed,
            w=params.w,
            T_u=params.T_u,
            T_l=params.T_l,
            mu_n=params.mu_n,
            sigma_n=params.sigma_n,
            proof_verify_sec=params.proof_verify_sec,
            B_l=params.B_l,
            h=params.h,
            c_lock=params.c_lock,
            block_tx_capacity=params.block_tx_capacity,
            miner_pool_per_shard=params.miner_pool_per_shard,
            driver_tick_sec=params.driver_tick_sec,
            warmup_sec=params.warmup_sec,
            measure_sec=params.measure_sec,
            drain_sec=params.drain_sec,
            time_scale=params.time_scale,
        )
        for protocol in params.protocols
        for N in params.shard_counts
        for rho in params.rho_values
        for lam in params.arrival_rates
        for seed in params.seeds
    ]

    return sorted(
        cases,
        key=lambda case: (
            case.system,
            case.N,
            case.rho,
            case.lambda_tx_per_sec,
            case.seed,
        ),
    )


def run_case(case: RunCase) -> dict[str, Any]:
    tracing_was_active = tracemalloc.is_tracing()
    if not tracing_was_active:
        tracemalloc.start()
    tracemalloc.reset_peak()

    process_cpu_start = time.process_time()
    resource_wall_start = time.perf_counter()
    try:
        with tempfile.TemporaryDirectory(
            prefix=f"sharder-{case.system}-N{case.N}-seed{case.seed}-"
        ) as state_directory:
            harness = PrototypeHarness(
                case,
                state_directory=(
                    Path(state_directory) if case.protocol == "sharder" else None
                ),
            )
            row = harness.run()
            python_heap_current_bytes, python_heap_peak_bytes = tracemalloc.get_traced_memory()
    finally:
        process_cpu_time_sec = time.process_time() - process_cpu_start
        resource_wall_time_sec = time.perf_counter() - resource_wall_start
        if not tracing_was_active:
            tracemalloc.stop()

    row.update(
        {
            "process_cpu_time_sec": process_cpu_time_sec,
            "resource_wall_time_sec": resource_wall_time_sec,
            "process_cpu_time_over_wall_ratio": (
                process_cpu_time_sec / resource_wall_time_sec
                if resource_wall_time_sec > 0.0
                else math.nan
            ),
            "python_heap_current_bytes": python_heap_current_bytes,
            "python_heap_peak_bytes": python_heap_peak_bytes,
            "worker_process_id": os.getpid(),
            "case_process_count": 1,
            "case_thread_count": case.N + 2,
        }
    )
    return row


def write_csv(rows: list[dict[str, Any]], output_path: Path) -> None:
    if not rows:
        raise ValueError(f"No rows available for {output_path}.")
    fieldnames = list(rows[0].keys())
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_json(payload: dict[str, Any], output_path: Path) -> None:
    with output_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, ensure_ascii=False)


def aggregate_runs(raw_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    group_fields = [
        "experiment_suite",
        "system",
        "N",
        "lambda_tx_per_sec",
        "rho",
        "w",
        "T_u_sec",
        "T_l_sec",
        "mu_n_sec",
        "sigma_n_sec",
        "proof_verify_sec",
        "B_l_bytes",
        "h_bytes",
        "capacity_digests_per_lower_block",
        "ordering_unit_kind",
        "block_tx_capacity",
        "miner_pool_per_shard",
        "driver_tick_sec",
        "warmup_sec",
        "measure_sec",
        "drain_sec",
        "time_scale",
    ]

    numeric_fields = [
        "generated_total",
        "generated_measured",
        "generated_cross_shard_measured",
        "generated_intra_shard_measured",
        "completed_total_during_measurement",
        "completed_cross_shard_during_measurement",
        "completed_intra_shard_during_measurement",
        "completed_total_measured",
        "completed_cross_shard",
        "completed_intra_shard",
        "incomplete_measured",
        "incomplete_cross_shard_measured",
        "total_completion_ratio_by_drain_end",
        "cross_shard_completion_ratio_by_drain_end",
        "total_completion_ratio",
        "cross_shard_completion_ratio",
        "measurement_window_completion_throughput_tps",
        "measurement_window_cross_shard_completion_throughput_tps",
        "measurement_window_intra_shard_completion_throughput_tps",
        "completed_total_ratio",
        "completed_cross_shard_ratio",
        "throughput_tps",
        "cross_shard_latency_mean_sec",
        "cross_shard_latency_median_sec",
        "cross_shard_latency_p95_sec",
        "cross_shard_latency_conditional_on_completion_mean_sec",
        "cross_shard_latency_conditional_on_completion_median_sec",
        "cross_shard_latency_conditional_on_completion_p95_sec",
        "cross_shard_latency_conditional_on_completion_sample_count",
        "intershard_messages_total",
        "intershard_messages_per_completed_cross_shard",
        "ordering_messages_total",
        "candidate_announcements_total",
        "digest_submissions_total",
        "submitted_burn_txs_total",
        "sharder_src_inclusion_mean_sec",
        "sharder_ordering_wait_mean_sec",
        "sharder_proof_time_mean_sec",
        "sharder_dst_inclusion_mean_sec",
        "duplicate_claim_rejections",
        "proof_validation_failures",
        "source_burn_validation_failures",
        "ordered_digests_total",
        "ordered_burn_txs_total",
        "lower_chain_physical_digest_input_rate_per_sim_sec",
        "lower_chain_physical_digest_output_rate_per_sim_sec",
        "ordering_physical_digest_capacity_rate_per_sim_sec",
        "ordering_offered_load_rate",
        "ordering_offered_load_factor",
        "ordering_output_rate",
        "ordering_capacity_per_round",
        "ordering_nominal_capacity_rate",
        "ordering_realized_scheduled_capacity_rate",
        "ordering_realized_service_fraction",
        "ordering_observation_duration_sec",
        "ordering_scheduled_duration_sec",
        "ordering_actual_rounds",
        "ordering_utilization",
        "lower_chain_burns_per_input_physical_digest",
        "lower_chain_burns_per_output_physical_digest",
        "lower_chain_rounds",
        "lower_chain_idle_rounds",
        "lower_chain_idle_ratio",
        "mean_candidate_pool_size",
        "ordering_mean_queue_length",
        "ordering_queue_p95_length",
        "ordering_max_queue_length",
        "ordering_queue_end_length",
        "shard_mempool_mean",
        "shard_claim_queue_mean",
        "block_batch_size_mean",
        "baseline_lock_wait_mean_sec",
        "baseline_coordination_latency_mean_sec",
        "runtime_wall_sec",
        "persistent_storage_bytes",
        "lower_persistent_storage_bytes",
        "shard_persistent_storage_bytes",
        "source_persistent_storage_bytes",
        "destination_persistent_storage_bytes",
        "state_claim_keys_count",
        "durable_consumed_claims",
        "state_pending_tx_count",
        "state_pending_claim_count",
        "state_reserved_claim_count",
        "state_destination_balance_account_count",
        "state_destination_total_credited",
        "state_source_account_count",
        "state_source_total_balance",
        "state_source_burn_output_count",
        "retained_source_outputs",
        "state_scheduled_action_count",
        "state_pending_digest_count",
        "state_candidate_pool_count",
        "state_inbox_message_count",
        "state_latest_state_roots_count",
        "state_total_shard_block_height",
        "shard_block_nominal_per_shard",
        "shard_block_interior_scheduled_count",
        "shard_block_interior_executed_count",
        "shard_block_interior_shortfall_count",
        "shard_block_terminal_excess_count",
        "shard_block_height_min",
        "shard_block_height_max",
        "shard_block_stop_catchup_count",
        "shard_block_stop_catchup_max_per_shard",
        "state_lower_chain_next_version",
        "process_cpu_time_sec",
        "resource_wall_time_sec",
        "process_cpu_time_over_wall_ratio",
        "python_heap_current_bytes",
        "python_heap_peak_bytes",
        "case_process_count",
        "case_thread_count",
    ]
    numeric_fields.extend(
        [
            "state_live_claim_retry_timer_count",
            "state_claim_request_waiter_count",
            "state_proof_receipt_batch_commit_count",
            "state_proof_receipt_batch_item_count",
            "state_proof_receipt_transition_count",
            "state_claim_request_batch_commit_count",
            "state_claim_request_batch_item_count",
            "state_claim_request_waiter_transition_count",
            "state_shard_persistence_call_count",
            "state_shard_persistence_bytes_written",
            "state_shard_persistence_fsync_wall_sec",
        ]
    )
    for kind in INBOX_MESSAGE_KINDS:
        numeric_fields.extend(
            [
                f"state_inbox_pending_{kind}_count",
                f"state_inbox_handled_{kind}_count",
            ]
        )
    for kind in SCHEDULED_ACTION_KINDS:
        numeric_fields.extend(
            [
                f"state_scheduled_pending_{kind}_count",
                f"state_scheduled_created_{kind}_count",
                f"state_scheduled_executed_{kind}_count",
            ]
        )

    grouped_rows: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in raw_rows:
        key = tuple(row[field] for field in group_fields)
        grouped_rows.setdefault(key, []).append(row)

    aggregated_rows: list[dict[str, Any]] = []
    for key, rows in sorted(grouped_rows.items(), key=lambda item: item[0]):
        aggregated_row = {field: value for field, value in zip(group_fields, key)}
        aggregated_row["num_runs"] = len(rows)
        aggregated_row["seed_list"] = ",".join(str(int(row["seed"])) for row in rows)

        for field in numeric_fields:
            values = np.array([float(row[field]) for row in rows], dtype=float)
            finite_values = values[np.isfinite(values)]
            aggregated_row[f"{field}_finite_n"] = int(finite_values.size)
            aggregated_row[f"{field}_nonfinite_n"] = int(
                values.size - finite_values.size
            )
            if finite_values.size == 0:
                aggregated_row[f"{field}_mean"] = math.nan
                aggregated_row[f"{field}_std"] = math.nan
                aggregated_row[f"{field}_ci95_halfwidth"] = math.nan
                aggregated_row[f"{field}_ci95_low"] = math.nan
                aggregated_row[f"{field}_ci95_high"] = math.nan
            else:
                mean_value = float(np.mean(finite_values))
                aggregated_row[f"{field}_mean"] = mean_value
                if finite_values.size < 2:
                    sample_std = math.nan
                    ci95_halfwidth = math.nan
                else:
                    sample_std = float(np.std(finite_values, ddof=1))
                    critical_value = student_t_critical_975(finite_values.size - 1)
                    ci95_halfwidth = (
                        critical_value * sample_std / math.sqrt(finite_values.size)
                    )
                aggregated_row[f"{field}_std"] = sample_std
                aggregated_row[f"{field}_ci95_halfwidth"] = ci95_halfwidth
                aggregated_row[f"{field}_ci95_low"] = mean_value - ci95_halfwidth
                aggregated_row[f"{field}_ci95_high"] = mean_value + ci95_halfwidth

        aggregated_rows.append(aggregated_row)

    return aggregated_rows


def locate_latest_des_aggregated_csv() -> Path | None:
    des_files = list(RESULTS_RUNS_DIR.glob("des_aggregated_metrics_*.csv"))
    if not des_files:
        return None
    return max(des_files, key=lambda path: path.stat().st_mtime)


def build_prototype_vs_des_rows(
    prototype_aggregated_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], Path | None]:
    des_path = locate_latest_des_aggregated_csv()
    if des_path is None:
        return [], None

    with des_path.open("r", encoding="utf-8") as handle:
        des_rows = list(csv.DictReader(handle))

    des_index: dict[tuple[str, int, float, float, int], dict[str, Any]] = {}
    for row in des_rows:
        if row["experiment_suite"] != "main_comparison":
            continue
        key = (
            str(row["system"]),
            int(float(row["N"])),
            float(row["lambda_tx_per_sec"]),
            float(row["rho"]),
            int(float(row["w"])),
        )
        des_index[key] = row

    comparison_rows: list[dict[str, Any]] = []
    for row in prototype_aggregated_rows:
        system = str(row["system"])
        key = (
            system,
            int(float(row["N"])),
            float(row["lambda_tx_per_sec"]),
            float(row["rho"]),
            int(float(row["w"])),
        )
        if key not in des_index:
            continue

        des_row = des_index[key]
        prototype_legacy_tps = float(row["throughput_tps_mean"])
        des_legacy_tps = float(des_row["throughput_tps_mean"])
        prototype_tps = float(
            row["measurement_window_completion_throughput_tps_mean"]
        )
        des_tps = float(
            des_row.get(
                "measurement_window_completion_throughput_tps_mean",
                des_row["throughput_tps_mean"],
            )
        )
        prototype_latency = float(
            row["cross_shard_latency_conditional_on_completion_mean_sec_mean"]
        )
        des_latency = float(
            des_row.get(
                "cross_shard_latency_conditional_on_completion_mean_sec_mean",
                des_row["cross_shard_latency_mean_sec_mean"],
            )
        )
        prototype_completion_ratio = float(
            row["cross_shard_completion_ratio_by_drain_end_mean"]
        )
        des_completion_ratio = float(
            des_row.get(
                "cross_shard_completion_ratio_by_drain_end_mean",
                des_row.get("completed_cross_shard_ratio_mean", math.nan),
            )
        )

        comparison_rows.append(
            {
                "system": key[0],
                "N": key[1],
                "lambda_tx_per_sec": key[2],
                "rho": key[3],
                "w": key[4],
                "prototype_num_runs": int(row["num_runs"]),
                "des_num_runs": int(des_row["num_runs"]),
                "prototype_measurement_window_completion_throughput_tps_mean": (
                    prototype_tps
                ),
                "prototype_measurement_window_completion_throughput_tps_std": float(
                    row["measurement_window_completion_throughput_tps_std"]
                ),
                "des_measurement_window_completion_throughput_tps_mean": des_tps,
                "des_measurement_window_completion_throughput_tps_std": float(
                    des_row.get(
                        "measurement_window_completion_throughput_tps_std",
                        des_row["throughput_tps_std"],
                    )
                ),
                "measurement_window_completion_throughput_gap_tps": (
                    prototype_tps - des_tps
                ),
                "measurement_window_completion_throughput_ratio_prototype_over_des": (
                    prototype_tps / des_tps if des_tps > 0.0 else math.nan
                ),
                "prototype_cross_shard_completion_ratio_by_drain_end": (
                    prototype_completion_ratio
                ),
                "des_cross_shard_completion_ratio_by_drain_end": des_completion_ratio,
                "cross_shard_completion_ratio_gap": (
                    prototype_completion_ratio - des_completion_ratio
                ),
                "prototype_cross_shard_latency_conditional_on_completion_mean_sec": (
                    prototype_latency
                ),
                "prototype_cross_shard_latency_conditional_on_completion_std_sec": float(
                    row[
                        "cross_shard_latency_conditional_on_completion_mean_sec_std"
                    ]
                ),
                "des_cross_shard_latency_conditional_on_completion_mean_sec": (
                    des_latency
                ),
                "des_cross_shard_latency_conditional_on_completion_std_sec": float(
                    des_row.get(
                        "cross_shard_latency_conditional_on_completion_mean_sec_std",
                        des_row["cross_shard_latency_mean_sec_std"],
                    )
                ),
                "conditional_latency_gap_sec": prototype_latency - des_latency,
                "conditional_latency_ratio_prototype_over_des": (
                    prototype_latency / des_latency if des_latency > 0.0 else math.nan
                ),
                # Legacy comparison columns are retained for consumers of earlier
                # prototype-vs-DES files.
                "prototype_throughput_tps_mean": prototype_legacy_tps,
                "prototype_throughput_tps_std": float(row["throughput_tps_std"]),
                "des_throughput_tps_mean": des_legacy_tps,
                "des_throughput_tps_std": float(des_row["throughput_tps_std"]),
                "throughput_gap_tps": prototype_legacy_tps - des_legacy_tps,
                "throughput_ratio_prototype_over_des": (
                    prototype_legacy_tps / des_legacy_tps
                    if des_legacy_tps > 0.0
                    else math.nan
                ),
                "prototype_cross_shard_latency_mean_sec": prototype_latency,
                "prototype_cross_shard_latency_std_sec": float(
                    row["cross_shard_latency_mean_sec_std"]
                ),
                "des_cross_shard_latency_mean_sec": des_latency,
                "des_cross_shard_latency_std_sec": float(
                    des_row["cross_shard_latency_mean_sec_std"]
                ),
                "latency_gap_sec": prototype_latency - des_latency,
                "latency_ratio_prototype_over_des": (
                    prototype_latency / des_latency if des_latency > 0.0 else math.nan
                ),
            }
        )

    comparison_rows.sort(
        key=lambda row: (
            str(row["system"]),
            int(row["N"]),
            float(row["rho"]),
            float(row["lambda_tx_per_sec"]),
        )
    )
    return comparison_rows, des_path


def build_optional_prototype_vs_des_rows(
    experiment_suite: str,
    prototype_aggregated_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], Path | None]:
    """Keep the reviewer-directed emulator independent of legacy DES discovery."""
    if experiment_suite == REVIEWER_DIRECTED_EMULATOR_SUITE:
        return [], None
    return build_prototype_vs_des_rows(prototype_aggregated_rows)


def default_workers() -> int:
    cpu_count = os.cpu_count() or 1
    return max(1, min(2, cpu_count // 16 if cpu_count >= 16 else 1))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the lightweight Sharder prototype.",
        epilog=(
            "Canonical reporting fields use measurement_window_* for completion "
            "throughput, *_completion_ratio_by_drain_end for cohort completion, "
            "and *_conditional_on_completion_* for latency. Legacy fields remain "
            "in the CSV and are defined in the run metadata."
        ),
    )
    parser.add_argument(
        "--serial",
        action="store_true",
        help="Run experiment cases serially for debugging.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of case workers in parallel mode. Defaults to a conservative cpu-based value.",
    )
    parser.add_argument(
        "--shards",
        type=parse_int_list,
        default=None,
        help="Comma-separated shard counts, e.g. 4,16,64",
    )
    parser.add_argument(
        "--loads",
        type=parse_float_list,
        default=None,
        help="Comma-separated offered loads in tx/s, e.g. 20,60,120,240",
    )
    parser.add_argument(
        "--rhos",
        type=parse_float_list,
        default=None,
        help="Comma-separated cross-shard ratios, e.g. 0.1,0.3,0.5",
    )
    parser.add_argument(
        "--seeds",
        type=parse_int_list,
        default=None,
        help="Comma-separated seed list, e.g. 11,22,33",
    )
    parser.add_argument(
        "--experiment-suite",
        type=str,
        default=None,
        help="Optional suite label written to the output rows.",
    )
    parser.add_argument(
        "--time-scale",
        type=parse_positive_float,
        default=None,
        help=(
            "Wall seconds per simulated second. Defaults to the model value "
            "(0.02); larger values reduce nominal time compression."
        ),
    )
    return parser.parse_args()


def apply_arg_overrides(params: PrototypeParams, args: argparse.Namespace) -> PrototypeParams:
    return PrototypeParams(
        shard_counts=args.shards if args.shards is not None else params.shard_counts,
        rho_values=args.rhos if args.rhos is not None else params.rho_values,
        arrival_rates=args.loads if args.loads is not None else params.arrival_rates,
        seeds=args.seeds if args.seeds is not None else params.seeds,
        protocols=params.protocols,
        experiment_suite=(
            args.experiment_suite
            if args.experiment_suite is not None
            else params.experiment_suite
        ),
        c_lock=params.c_lock,
        w=params.w,
        T_u=params.T_u,
        T_l=params.T_l,
        mu_n=params.mu_n,
        sigma_n=params.sigma_n,
        proof_verify_sec=params.proof_verify_sec,
        B_l=params.B_l,
        h=params.h,
        block_tx_capacity=params.block_tx_capacity,
        miner_pool_per_shard=params.miner_pool_per_shard,
        driver_tick_sec=params.driver_tick_sec,
        warmup_sec=params.warmup_sec,
        measure_sec=params.measure_sec,
        drain_sec=params.drain_sec,
        time_scale=(
            args.time_scale if args.time_scale is not None else params.time_scale
        ),
    )


def main() -> None:
    args = parse_args()
    ensure_output_dirs()
    timestamp = timestamp_now()

    params = apply_arg_overrides(PrototypeParams(), args)
    cases = build_cases(params)

    raw_rows: list[dict[str, Any]] = []
    if args.serial:
        for case in cases:
            raw_rows.append(run_case(case))
    else:
        workers = args.workers or default_workers()
        with ProcessPoolExecutor(max_workers=workers) as executor:
            future_map = {executor.submit(run_case, case): case for case in cases}
            for future in as_completed(future_map):
                raw_rows.append(future.result())

    raw_rows.sort(
        key=lambda row: (
            str(row["system"]),
            int(row["N"]),
            float(row["rho"]),
            float(row["lambda_tx_per_sec"]),
            int(row["seed"]),
        )
    )
    aggregated_rows = aggregate_runs(raw_rows)
    comparison_rows, des_reference_path = build_optional_prototype_vs_des_rows(
        params.experiment_suite,
        aggregated_rows,
    )

    raw_csv_path = RESULTS_PROTOTYPE_DIR / f"prototype_run_metrics_{timestamp}.csv"
    aggregated_csv_path = RESULTS_PROTOTYPE_DIR / f"prototype_aggregated_metrics_{timestamp}.csv"
    metadata_json_path = RESULTS_PROTOTYPE_DIR / f"prototype_run_meta_{timestamp}.json"
    comparison_csv_path = RESULTS_PROTOTYPE_DIR / f"prototype_vs_des_{timestamp}.csv"

    write_csv(raw_rows, raw_csv_path)
    write_csv(aggregated_rows, aggregated_csv_path)
    if comparison_rows:
        write_csv(comparison_rows, comparison_csv_path)

    metadata = {
        "script": "code/sharder_prototype.py",
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "metrics_schema_version": METRICS_SCHEMA_VERSION,
        "protocol_contract": artifact_protocol_contract(),
        "generated_at_local": datetime.now().isoformat(timespec="seconds"),
        "study_scope": "normal-case single-host threaded emulator only",
        "time_scaling": time_scaling_metadata(params.time_scale),
        "environment": environment_metadata(),
        "deployment_model": {
            "shard_nodes_per_case": "N local shard threads",
            "lower_chain_nodes_per_case": 1,
            "client_driver_per_case": 1,
            "network_model": "queue-based local delivery with scaled timing and delayed message injection",
            "upper_chain_model": "simplified PoW / Block-DAG producer with effective interval T_u / w",
            "lower_chain_model": "periodic ordering node with capacity floor(B_l / h) digests per round",
            "vrf_sortition_model": "minimum VRF-style ticket among successful shard miners observed in the current lower-chain window",
            "sharder_state_storage": (
                "one per-shard temporary durable JSON state document combining source "
                "accounts/burns, destination balances/consumed keys, and committed block "
                "context, source-checkpoint ancestry, durable authenticated claim-request "
                "waiters, and an idempotent publication outbox; "
                "measured before automatic cleanup"
            ),
            "lower_chain_state_storage": (
                "one temporary durable JSON document atomically retaining ordered source "
                "prefixes, version/header progress, finalized publication replay records, "
                "accepted EOCs, and pending epoch-transition ACK state; measured before "
                "automatic cleanup"
            ),
        },
        "execution_placement": {
            "main_process_id": os.getpid(),
            "worker_process_ids": sorted(
                {int(row["worker_process_id"]) for row in raw_rows}
            ),
            "worker_processes_effective": (
                0 if args.serial else (args.workers or default_workers())
            ),
            "case_placement": (
                "serial cases in the main Python process"
                if args.serial
                else "one case at a time per ProcessPoolExecutor worker process"
            ),
            "threads_per_case": (
                "N shard protocol threads + 1 lower-chain protocol thread + "
                "1 client-generator protocol thread, all in the same case process; "
                "the worker's main thread supervises them"
            ),
            "network_placement": "single host; no sockets or remote machines",
            "cpu_affinity": "not pinned; OS scheduler placement",
        },
        "implementation_disclosure": {
            "claim_key_schema": (
                "SHA-256 over the byte domain sharder/claim-key/v1 followed by u32be "
                "source_shard, raw32 tx_id (integer IDs use u256be), and u32be output_index; "
                "destination shard is proof-bound but not part of output identity"
            ),
            "proof_material_commitment": (
                "request-independent local SHA-256 checksum over the durably retained output, "
                "fixed source path, source SC, lower header/FC/list path, and ancestry context; "
                "it is not a wire field and is never sent as proof authentication"
            ),
            "claim_request_and_response_authentication": (
                "the request encodes an exact 68-byte core (including a destination-bound "
                "16-byte mock header and the full source checkpoint/transaction/output/claim "
                "locator) plus a deterministic 64-byte mock signature. Its 16-byte request ID "
                "is SHA-256(sharder/proof-request-id/v1 || signed_request132) truncated to 128 "
                "bits. The provider response uses a separate deterministic 64-byte two-hash "
                "mock authenticator over request_id and the complete proof. These mock bytes "
                "are not Ed25519 signatures"
            ),
            "burn_output_wire_encoding": (
                "exact 84 bytes: u32be source shard, u32be destination shard, raw32 txid, "
                "u32be output index, raw32 receiver, and u64be amount. Emulator integer txids "
                "use u256be; receiver labels map to raw32 as SHA-256(sharder/receiver-id/v1 || "
                "UTF-8 label) without padding or truncation"
            ),
            "finality_context_model": (
                "epoch-aware structural 11-of-16 mock certificates for source checkpoints, "
                "lower finality, and EOCs. Each carries a 2-byte bitmap and an ordered list of "
                "11 distinct in-committee signer entries; every per-seat SHA-256 mock "
                "authenticator binds role, epoch, deterministic committee, signed digest, "
                "seat, and signer identity. Source SCs bind the canonical checkpoint core, "
                "lower FCs bind the complete lower header, and EOC QCs bind the EOC hash. "
                "These are structural deterministic emulations, not Ed25519 signatures or "
                "execution of a BFT protocol"
            ),
            "mock_certificate_execution": {
                "committee_size": MOCK_COMMITTEE_SIZE,
                "f_byzantine": MOCK_COMMITTEE_F,
                "quorum": MOCK_COMMITTEE_QUORUM,
                "signer_bitmap_bytes": MOCK_SIGNER_BITMAP_BYTES,
                "rejects": (
                    "missing/tampered/wrong-core certificates, bitmap/list mismatch, "
                    "duplicate or out-of-committee seats, and insufficient quorum"
                ),
                "cryptographic_boundary": (
                    "the emulator checks deterministic per-seat hash authenticators; it does "
                    "not generate or verify real Ed25519 signatures"
                ),
                "representation_note": (
                    "seat and signer identifiers are explicit decoded emulator fields for "
                    "structural validation. The 822/706/760 constants are the separate "
                    "analytical wire schema (bitmap plus raw 64-byte signatures), not Python "
                    "JSON object sizes"
                ),
            },
            "source_checkpoint_ancestry": (
                "only digest-bearing source burn blocks advance the durable mock source-"
                "certified checkpoint H(epoch, source shard, height, previous checkpoint, "
                "block hash, burn-output root). Multiple source checkpoints may pipeline; durable "
                "outbox replay is by increasing block height, and the lower emulator accepts "
                "only a monotone contiguous hash-chain prefix with one successor per "
                "predecessor. Destination-only/intra-only blocks do not advance this chain"
            ),
            "epoch_model": (
                f"the run begins at emulator epoch {EMULATOR_EPOCH}; each source can atomically "
                "enter FREEZING to establish a cutoff, drain all certification/lower-publication "
                "work, and then publish a separate EOC. The lower node orders one valid EOC per "
                "shard, finalizes a transition record binding all sealed tips/cutoffs/EOC hashes, "
                "and retransmits it until every shard durably applies and acknowledges it. New-"
                "epoch burns are admitted only after the local transition commit"
            ),
            "merkle_witness_execution": (
                "a fixed depth-20 sparse burn-output tree with capacity 2^20 and slot=16*t+j "
                "for t<2^16 and j<16. EMPTY subtree hashes are precomputed and only occupied "
                "branches are materialized. An occupied leaf hashes only the exact 84-byte "
                "output under the sharder/source-burn/output-leaf/v1 byte domain; source_tx_index "
                "is not repeated in the leaf. Each proof carries exactly 20 sibling hashes; "
                "directions derive from the authenticated request locator, so no source leaf "
                "index/count/direction fields are in the response. The lower list remains a "
                "separate fixed-capacity (1024-leaf, depth-10) domain-separated tree whose source "
                "leaf contains only canonical scid. Neither tree is a full account-state trie"
            ),
            "source_sparse_tree_hash_boundary": (
                "the source proposer hashes every accepted exact-84-byte output leaf and every "
                "unique occupied ancestor while reusing shared branches; EMPTY subtrees are "
                "precomputed without allocating 2^20 leaves. Lower validation reconstructs the "
                "root and verifies each retained 20-sibling path; destination validation hashes "
                "one output leaf plus 20 internal nodes. These operations execute and contribute "
                "to measured process CPU/memory, but the prototype CSV has no separate hash-op "
                "counter. The normalized resource model is the accounting authority and charges "
                "the reproducible no-reuse rule of 21 hashes per occupied output"
            ),
            "source_transaction_output_model": (
                "the current workload TransactionRecord carries one burn output and may use any "
                "j in [0,15]. The fixed tree, digest reconstruction, and proof verifier support "
                "multiple distinct j slots for the same authenticated source transaction index; "
                "multi-output transaction creation is not generated by the workload driver"
            ),
            "lower_membership_binding": (
                "the lower header binds ordered_records_root, record_count, and "
                "start_global_version; its structural 11-of-16 mock FC binds the whole header. "
                "A claim includes both the structural source SC and lower FC, carries the "
                "source-record index and lower inclusion path, and ordered_version "
                "must equal start_global_version + record_index"
            ),
            "destination_claim_state_machine": (
                "validated claims enter a volatile reservation set; only destination block "
                "production atomically inserts the consumed key and credits the receiver"
            ),
            "source_burn_state_machine": (
                "source blocks validate registered sender, exact nonce, positive amount, "
                "sufficient balance, and unique output identity, then atomically debit the "
                "account and create a persistent immutable TENTATIVE output plus certification "
                "task. A valid mock source certificate advances it to SOURCE_CERTIFIED; valid "
                "lower FC membership advances it to LOWER_FINALIZED/claimable; a durable "
                "destination receipt is recorded as CLAIMED observation only"
            ),
            "shard_block_transaction_boundary": (
                "a state-changing shard block builds complete source and destination candidates "
                "in memory and publishes both, plus block height/hash/state root, through one "
                "atomic-replace JSON commit before emitting candidate or digest messages"
            ),
            "shard_block_schedule": (
                "deadlines are anchored at k*(T_u/w) from the common case start and restricted "
                "to the half-open simulated horizon [0,D), D=warmup+measure+drain. A delayed "
                "shard catches up every interior k before post-join measurement; the deadline "
                "at exactly D never executes. Stop-catch-up counters include every interior "
                "block physically completed at or after D, including work already in flight; "
                "its CPU, heap, storage, and wall time remain in the resource totals"
            ),
            "source_output_retention": (
                "every durable burn output retains reusable request-independent material: the "
                "exact output semantics, its 20-sibling source path, source block/ancestry/SC, "
                "and lower header/FC/list membership. Request ID, response envelope, and 64-byte "
                "response authenticator are materialized only for a pull and are not retained "
                "with that bundle. A deterministic destination receipt records CLAIMED, but "
                "receipt-based source garbage collection is disabled, so all outputs remain "
                "retained for the full run"
            ),
            "receipt_gc_enabled": False,
            "source_account_workload_model": (
                "each Sharder shard pre-registers a fixed workload set of "
                f"{WORKLOAD_SENDERS_PER_SHARD} sender accounts; the client driver uses only "
                "that set with sequential nonces and a declared emulator genesis balance of "
                f"{SourceLedger.DEFAULT_GENESIS_BALANCE} units per sender"
            ),
            "crash_recovery_boundary": (
                "AtomicShardStateStore uses one atomic-replace document per shard. Reservations "
                "are deliberately volatile, so a pre-commit crash permits retry; a restart after "
                "replace observes the complete mixed source/destination block, never one "
                "component. LowerChainNode separately atomically persists ordered tips/heights, "
                "next version/header/round progress, finalized publication replay state, accepted "
                "EOCs, and pending transition/ACK state before emission. On restart it replays "
                "every durable finalized ordinary source record in version order plus each "
                "unacknowledged transition; exact source replay is idempotent and never allocates "
                "a new version. If lower crashes after accepting a source publication or EOC "
                "but before finalizing its volatile input queue, every live shard periodically "
                "resubmits the corresponding durable outbox task; a shard restart performs the "
                "same replay immediately. Exact EOC retries are collapsed within and across "
                "rounds, while conflicting same-source EOCs in one batch are all rejected. Formal "
                "run_case removes temporary stores only after capturing the row snapshot"
            ),
            "durable_publication_outbox": (
                "the same atomic shard document first stores a source-certification task and, "
                "after mock certification, a complete lower-publication task with burn "
                "transactions and witnesses. Transport acknowledgement never clears a certified "
                "publication; only durable validation of its lower FC and list membership does. "
                "Each source-block/EOC task arms a retry after max(2*T_l, 4*mu_n, 0.001) "
                "simulation seconds and keeps rearming until its durable state transition removes "
                "the task. The lower node deduplicates replay by publication ID; same-batch EOC "
                "duplicates are collapsed by source/hash. There is no proof-delivery "
                "push outbox: finalized bundles remain durable and are returned by the pull provider"
            ),
            "claim_transport": (
                "pull-only: claimant request followed by provider proof response. The analytical "
                "wire accounting uses a 132-byte signed request and a 3048-byte request-bound "
                "full-object on-wire response with no certificate-cache dependency. The response "
                "includes its 16-byte request ID, response framing, the 822-byte "
                "signed source record, 344-byte lower header, 706-byte lower FC, lower index plus "
                "10 siblings, exact 84-byte output, exactly 20 source siblings, and dynamic 64-byte "
                "provider signature; the verifier derives source-tree position/directions from "
                "the retained authenticated request locator. Only reusable proof material is durable; the response "
                "envelope and deterministic 64-byte mock provider authenticator are generated per "
                "request. The emulator does not execute Ed25519. Destination receipt observation "
                "is outside this two-message critical path and never triggers source GC"
            ),
            "epoch_control_wire_accounting": (
                "a separate certified EOC is 54 bytes of canonical core plus a 2-byte bitmap and "
                "11 64-byte signatures in the analytical schema (760 bytes total). A transition "
                "payload is exactly 20 + 76*N bytes. The emulator enforces the same bitmap/list/"
                "quorum structure with per-seat mock hashes for EOC and transition FC validation. "
                "Epoch-control traffic is not folded into the "
                "steady-state source-checkpoint DES accounting"
            ),
            "proof_verification_delay_sim_sec": params.proof_verify_sec,
            "proof_verification_delay_kind": (
                "fixed scheduled simulation-time delay after executable commitment, Merkle, "
                "and structural mock-certificate validation"
            ),
            "proof_verification_delay_wall_sec_at_time_scale": (
                params.proof_verify_sec * params.time_scale
            ),
            "physical_digest_definition": (
                "one submitted source block containing one or more burn transactions"
            ),
            "digest_rate_denominator": (
                "configured warmup + measurement + drain duration in simulated seconds; "
                "the corresponding counters cover the same full case lifetime"
            ),
            "ordering_utilization_definition": (
                "ordered physical digests divided by lower-chain rounds times "
                "floor(B_l / h) digest slots"
            ),
        },
        "metric_definitions": {
            "measurement_window": "[warmup_sec, warmup_sec + measure_sec)",
            "completed_total_during_measurement": (
                "all completion events in the measurement window, irrespective of "
                "arrival cohort; used for measurement-window completion throughput"
            ),
            "completed_cross_shard_during_measurement": (
                "cross-shard completion events in the measurement window, irrespective "
                "of arrival cohort"
            ),
            "measurement_window_completion_throughput_tps": (
                "completed_total_during_measurement / measure_sec"
            ),
            "drain_end_completion_ratio": (
                "transactions arriving in the measurement window that complete by the "
                "configured drain end, divided by measurement-window arrivals"
            ),
            "conditional_cross_shard_latency": (
                "latency of cross-shard transactions arriving in the measurement "
                "window and completing by drain end; incomplete transactions are excluded"
            ),
            "ordering_unit_kind": "physical_source_block_digest",
            "ordering_observation_duration_sec": (
                "configured warm-up + measurement + drain duration in simulated seconds"
            ),
            "ordering_actual_rounds": (
                "number of lower-chain release rounds actually processed"
            ),
            "shard_block_schedule_reconciliation": (
                "K=ceil(D/(T_u/w))-1 deadlines per shard; H0=K*N; interior executed="
                "sum(min(h_i,K)); S=sum(max(K-h_i,0)); E=sum(max(h_i-K,0)); "
                "state_total_shard_block_height=H0-S+E. Min/max heights and blocks completed "
                "at or after D (including an in-flight crossing) are recorded after every worker "
                "joins. Transaction completion uses actual post-commit wall time and cannot be "
                "retroactively placed inside the half-open drain"
            ),
            "ordering_offered_load_rate": (
                "observed physical-digest submissions / "
                "ordering_observation_duration_sec"
            ),
            "ordering_offered_load_factor": (
                "ordering_offered_load_rate / ordering_nominal_capacity_rate"
            ),
            "ordering_output_rate": (
                "ordered physical digests / ordering_observation_duration_sec"
            ),
            "ordering_nominal_capacity_rate": (
                "ordering_capacity_per_round / T_l_sec"
            ),
            "ordering_realized_scheduled_capacity_rate": (
                "ordering_actual_rounds * ordering_capacity_per_round / "
                "ordering_observation_duration_sec"
            ),
            "ordering_realized_service_fraction": (
                "ordered physical digests / "
                "(ordering_actual_rounds * ordering_capacity_per_round)"
            ),
            "state_claim_keys_count": "destination-block-committed consumed keys only",
            "durable_consumed_claims": (
                "count of durable destination consumed-key receipts; equal to "
                "state_claim_keys_count under the current schema"
            ),
            "state_pending_claim_count": "verified claims queued for destination blocks",
            "state_reserved_claim_count": (
                "verified output identities reserved but not yet destination-block committed"
            ),
            "state_destination_total_credited": (
                "sum of amounts atomically credited by committed destination claims"
            ),
            "source_burn_validation_failures": (
                "source transactions rejected before debit/output creation because an account, "
                "nonce, balance, amount, destination, or output-identity check failed"
            ),
            "state_source_account_count": "registered source accounts at case end",
            "state_source_total_balance": "sum of source account balances at case end",
            "state_source_burn_output_count": (
                "persisted immutable source burn receipts at case end"
            ),
            "retained_source_outputs": (
                "all durable source burn outputs retained at case end; no receipt-based GC is "
                "assumed, so this is not an unclaimed-only count"
            ),
        },
        "backward_compatible_metric_fields": {
            "completed_total_measured": (
                "measurement-arrival cohort completed by drain end"
            ),
            "completed_cross_shard": (
                "cross-shard measurement-arrival cohort completed by drain end"
            ),
            "completed_total_ratio": "alias of total_completion_ratio_by_drain_end",
            "completed_cross_shard_ratio": (
                "alias of cross_shard_completion_ratio_by_drain_end"
            ),
            "total_completion_ratio": "alias of total_completion_ratio_by_drain_end",
            "cross_shard_completion_ratio": (
                "alias of cross_shard_completion_ratio_by_drain_end"
            ),
            "throughput_tps": (
                "legacy field: completed_total_measured / measure_sec; use "
                "measurement_window_completion_throughput_tps for output-window throughput"
            ),
            "cross_shard_latency_mean_sec": (
                "alias of cross_shard_latency_conditional_on_completion_mean_sec"
            ),
            "cross_shard_latency_median_sec": (
                "alias of cross_shard_latency_conditional_on_completion_median_sec"
            ),
            "cross_shard_latency_p95_sec": (
                "alias of cross_shard_latency_conditional_on_completion_p95_sec"
            ),
            "lower_chain_physical_digest_output_rate_per_sim_sec": (
                "alias of ordering_output_rate"
            ),
            "ordering_physical_digest_capacity_rate_per_sim_sec": (
                "alias of ordering_nominal_capacity_rate"
            ),
            "ordering_utilization": (
                "alias of ordering_realized_service_fraction"
            ),
            "lower_chain_rounds": "alias of ordering_actual_rounds",
        },
        "resource_instrumentation": {
            "process_cpu_time_sec": (
                "time.process_time delta for the case process; includes all case threads"
            ),
            "process_cpu_time_over_wall_ratio": (
                "process CPU-time delta divided by the same run_case wall-time interval"
            ),
            "python_heap_current_bytes": (
                "tracemalloc current traced Python allocation bytes at case end; not RSS"
            ),
            "python_heap_peak_bytes": (
                "tracemalloc peak traced Python allocation bytes during the case; not RSS"
            ),
            "native_memory_limitation": (
                "tracemalloc excludes untraced native/library allocations and must not be "
                "interpreted as resident-set size (RSS)"
            ),
            "persistent_storage_bytes": (
                "physical lower_persistent_storage_bytes plus the physical bytes of every unified "
                "per-shard atomic state document, measured after thread shutdown and before per-"
                "case temporary-directory cleanup. Baseline remains 0 because it does not enable "
                "durable Sharder/lower state; driver outputs are excluded"
            ),
            "lower_persistent_storage_bytes": (
                "physical byte size of the atomic lower-chain JSON document retaining finalized "
                "ordered prefixes/publication replay records and epoch-transition recovery state"
            ),
            "shard_persistent_storage_bytes": (
                "sum of physical byte sizes of the unified atomic per-shard JSON documents; "
                "persistent_storage_bytes is exactly this field plus "
                "lower_persistent_storage_bytes for every raw run row"
            ),
            "source_persistent_storage_bytes": (
                "canonical serialized logical bytes of each persisted source component "
                "(accounts, all retained burn outputs/proof records, and durable publication "
                "outbox), summed across shards; the shared document envelope is excluded"
            ),
            "destination_persistent_storage_bytes": (
                "canonical serialized logical bytes of each persisted destination component "
                "(balances and durable consumed-claim receipts), summed across shards; the shared "
                "document envelope is excluded"
            ),
            "storage_component_accounting_note": (
                "persistent_storage_bytes equals lower_persistent_storage_bytes plus "
                "shard_persistent_storage_bytes. Source and destination fields are logical component "
                "serializations inside the shard documents, so their sum is not an additive "
                "decomposition of the physical total and excludes shard envelopes/block context"
            ),
            "state_count_timing": "post-shutdown snapshot after all case threads join",
            "state_inbox_message_count_note": (
                "queue sizes are read only after producers and consumers have stopped; "
                "per-kind pending/handled fields reconcile the aggregate backlog"
            ),
            "scheduler_and_persistence_counters": (
                "per-kind scheduled-action and inbox counters, one-live claim retry timers, "
                "durable waiter counts, bounded waiter/receipt batch commits, physical shard "
                "state writes/bytes, and fsync wall time are post-join run-level diagnostics"
            ),
        },
        "statistical_summary": {
            "standard_deviation": (
                "sample standard deviation across finite seed results (ddof=1)"
            ),
            "confidence_interval": (
                "two-sided 95% Student-t interval: mean +/- t_(0.975,n-1)*s/sqrt(n)"
            ),
            "critical_values": (
                "embedded exact lookup for df=1..30; Cornish-Fisher approximation above 30"
            ),
            "ci_fields": "*_ci95_halfwidth, *_ci95_low, *_ci95_high",
        },
        "out_of_scope": [
            "network partition",
            "cryptographic signature forgery resistance; finality authentication is mocked",
            "adaptive Byzantine scheduling",
            "abnormal block replacement",
            "super committee intervention",
            "full account-state-trie Merkle construction or verification",
            "digital signature generation or verification",
            "BFT consensus protocol execution",
            "socket-based or multi-host networking",
            "power-loss durability beyond file fsync plus atomic replace",
        ],
        "parameters": asdict(params),
        "num_cases": len(cases),
        "parallel_mode": not args.serial,
        "workers_requested": args.workers,
        "workers_effective": None if args.serial else (args.workers or default_workers()),
        "des_reference_file": (
            str(des_reference_path.relative_to(REPO_ROOT)) if des_reference_path is not None else None
        ),
        "output_files": {
            "raw_csv": str(raw_csv_path.relative_to(REPO_ROOT)),
            "aggregated_csv": str(aggregated_csv_path.relative_to(REPO_ROOT)),
            "metadata_json": str(metadata_json_path.relative_to(REPO_ROOT)),
            "prototype_vs_des_csv": (
                str(comparison_csv_path.relative_to(REPO_ROOT)) if comparison_rows else None
            ),
        },
    }
    write_json(metadata, metadata_json_path)

    print("Generated prototype outputs.")
    print(f"Raw run metrics CSV: {raw_csv_path}")
    print(f"Aggregated metrics CSV: {aggregated_csv_path}")
    print(f"Metadata JSON: {metadata_json_path}")
    if comparison_rows:
        print(f"Prototype-vs-DES CSV: {comparison_csv_path}")
    else:
        print("Prototype-vs-DES CSV: not generated (no matching DES aggregated CSV found).")


if __name__ == "__main__":
    main()
