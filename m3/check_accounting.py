"""Independent closed-form audit of changed end-to-end resource charges."""
from pathlib import Path
import sys,random,json
sys.path.insert(0,str(Path(__file__).resolve().parent/'code'))
from extended_des import extended_cost,VARIANTS

def expected(system,p,a,d,k,policy):
    incidence=p*d if policy=='All' else k
    if system=='sharder':
        core=(76710+41890*p+3180*a,495+456*p+25*a,16383+169*p+389*a,510+55*p+2*a)
    else:
        core=(76710+17558*p,495+203*p,16383+48*p+357*a,510+44*p)
    push=(d*(1066+832*p+88*a),12*d+11*incidence,d*(1024+p+21*a),d*(2+p+a))
    return core if policy=='Pull-only' else tuple(x+y for x,y in zip(core,push))

def main():
    rng=random.Random(20261210);cases=[]
    for n in [4,16,64,128,256]:
        for _ in range(100):
            p=rng.randrange(1,257);a=rng.randrange(p,64*p+1);d=rng.randrange(1,min(n,a)+1)
            k=rng.randrange(max(p,d),min(p*d,a)+1)
            for variant,(system,policy,batched) in VARIANTS.items():
                c=extended_cost(system,p,a,n,d,k,variant)
                actual=(c.total_bytes,c.signature_verifications,c.hash_verifications,c.service_units)
                assert actual==expected(system,p,a,d,k,policy),(variant,p,a,d,k,actual)
                assert sum(c.byte_components.values())==c.total_bytes
                if variant=='sharder_pull_only':
                    original=extended_cost(system,p,a,n,d,k,'sharder_all')
                    for field in ['retention_materialization_bytes','retention_materialization_signature_verifications','retention_materialization_hash_verifications','retention_materialization_service_units','claim_proof_signature_verifications','claim_proof_hash_verifications','claim_proof_service_units','proof_bytes','shared_committee_bytes','source_candidate_dissemination_bytes','source_attestation_collection_bytes']:
                        assert getattr(c,field)==getattr(original,field),field
                if policy=='Local':
                    allvar='sharder_all' if system=='sharder' else 'coe_all'
                    original=extended_cost(system,p,a,n,d,k,allvar)
                    assert c.total_bytes==original.total_bytes and c.hash_verifications==original.hash_verifications and c.service_units==original.service_units
                cases.append((n,p,a,d,k,variant))
    out={'tested_release_shapes':500,'variant_checks':len(cases),'resource_component_checks':4*len(cases),
        'Local_changes_only_destination_source_certificate_checks':True,
        'pull_only_preserves_certification_consensus_retention_and_full_proof_costs':True,
        'batched_coe_keeps_application_metadata_and_hash_work':True}
    dest=Path(__file__).resolve().parent/'accounting_audit.json';dest.write_text(json.dumps(out,indent=2),encoding='utf-8');print(json.dumps(out))

if __name__=='__main__':main()
