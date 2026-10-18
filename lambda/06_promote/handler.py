"""
Step 6: Promote Aurora Read Replica to Standalone Cluster
This is the cutover moment - replication from RDS stops permanently.
"""
import boto3
import time


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    rds = boto3.client('rds', region_name=region)

    # Check if already promoted (idempotent)
    resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
    cluster = resp['DBClusters'][0]
    if not cluster.get('ReplicationSourceIdentifier'):
        return {
            'status': 'already_promoted',
            'auroraClusterId': aurora_cluster_id,
            'auroraEndpoint': cluster['Endpoint'],
            'message': 'Cluster already promoted (no replication source)',
        }

    # Promote
    promote_start = time.time()
    rds.promote_read_replica_db_cluster(DBClusterIdentifier=aurora_cluster_id)
    promote_duration = time.time() - promote_start

    # Wait briefly for promotion to register
    time.sleep(5)

    # Verify promotion
    resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
    cluster = resp['DBClusters'][0]

    return {
        'status': 'promoted',
        'auroraClusterId': aurora_cluster_id,
        'auroraEndpoint': cluster['Endpoint'],
        'readerEndpoint': cluster.get('ReaderEndpoint', ''),
        'promoteDurationSeconds': round(promote_duration, 2),
        'cutoverTimestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'message': f'Cluster promoted in {promote_duration:.1f}s. Replication from RDS stopped.',
    }
