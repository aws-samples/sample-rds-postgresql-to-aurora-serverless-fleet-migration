"""
Step 5: Pre-Cutover Validation
Verifies Aurora cluster is healthy and ready for promotion.
"""
import boto3


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    rds = boto3.client('rds', region_name=region)
    checks = []

    # Check 1: Cluster is available
    resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
    cluster = resp['DBClusters'][0]
    if cluster['Status'] == 'available':
        checks.append({'check': 'cluster_status', 'result': 'PASS'})
    else:
        checks.append({'check': 'cluster_status', 'result': 'FAIL', 'detail': cluster['Status']})

    # Check 2: Instance is available
    instance_id = f'{aurora_cluster_id}-instance-1'
    try:
        resp = rds.describe_db_instances(DBInstanceIdentifier=instance_id)
        inst = resp['DBInstances'][0]
        if inst['DBInstanceStatus'] == 'available':
            checks.append({'check': 'instance_status', 'result': 'PASS'})
        else:
            checks.append({'check': 'instance_status', 'result': 'FAIL', 'detail': inst['DBInstanceStatus']})
    except Exception as e:
        checks.append({'check': 'instance_status', 'result': 'FAIL', 'detail': str(e)})

    # Check 3: Replication source is set (confirms it's still a replica)
    if cluster.get('ReplicationSourceIdentifier'):
        checks.append({'check': 'replication_active', 'result': 'PASS'})
    else:
        checks.append({'check': 'replication_active', 'result': 'WARN', 'detail': 'No replication source - may already be promoted'})

    # Check 4: Endpoint is resolvable
    endpoint = cluster.get('Endpoint', '')
    if endpoint:
        checks.append({'check': 'endpoint_exists', 'result': 'PASS', 'detail': endpoint})
    else:
        checks.append({'check': 'endpoint_exists', 'result': 'FAIL'})

    # Determine overall status
    failures = [c for c in checks if c['result'] == 'FAIL']
    if failures:
        raise Exception(
            f'Pre-cutover validation failed for {aurora_cluster_id}: '
            + '; '.join(f"{c['check']}: {c.get('detail', 'FAIL')}" for c in failures)
        )

    return {
        'status': 'passed',
        'auroraClusterId': aurora_cluster_id,
        'auroraEndpoint': endpoint,
        'checks': checks,
        'message': f'{len(checks)} checks run, all passed',
    }
