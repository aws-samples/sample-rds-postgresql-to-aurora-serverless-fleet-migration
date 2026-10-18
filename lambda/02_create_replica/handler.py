"""
Step 2: Create Aurora Cluster as Read Replica of RDS PostgreSQL
"""
import boto3
import json


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_arn = event.get('sourceInstanceArn') or event.get('validateResult', {}).get('sourceInstanceArn')
    engine_version = event.get('targetEngineVersion', '15.13')
    subnet_group = event.get('subnetGroupName') or event.get('validateResult', {}).get('subnetGroupName')
    security_groups = event.get('securityGroupIds', [])
    min_acu = event.get('minACU', 2)
    max_acu = event.get('maxACU', 24)

    rds = boto3.client('rds', region_name=region)
    aurora_cluster_id = f'{cluster_id}-aurora'

    # Check if cluster already exists (idempotent)
    try:
        existing = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
        if existing['DBClusters']:
            cluster = existing['DBClusters'][0]
            return {
                'status': 'exists',
                'auroraClusterId': aurora_cluster_id,
                'auroraClusterArn': cluster['DBClusterArn'],
                'auroraEndpoint': cluster['Endpoint'],
                'message': 'Aurora cluster already exists (resuming)',
            }
    except rds.exceptions.DBClusterNotFoundFault:
        pass  # Expected - cluster doesn't exist yet

    # Create Aurora cluster as read replica
    params = {
        'DBClusterIdentifier': aurora_cluster_id,
        'Engine': 'aurora-postgresql',
        'EngineVersion': engine_version,
        'ReplicationSourceIdentifier': source_arn,
        'DBSubnetGroupName': subnet_group,
        'ServerlessV2ScalingConfiguration': {
            'MinCapacity': float(min_acu),
            'MaxCapacity': float(max_acu),
        },
        'Tags': [
            {'Key': 'Project', 'Value': 'aurora-migration'},
            {'Key': 'SourceInstance', 'Value': event.get('sourceInstanceId', '')},
            {'Key': 'MigrationClusterId', 'Value': cluster_id},
        ],
    }

    if security_groups:
        params['VpcSecurityGroupIds'] = security_groups

    response = rds.create_db_cluster(**params)
    cluster = response['DBCluster']

    return {
        'status': 'created',
        'auroraClusterId': aurora_cluster_id,
        'auroraClusterArn': cluster['DBClusterArn'],
        'auroraEndpoint': cluster.get('Endpoint', 'pending'),
        'message': f'Aurora cluster {aurora_cluster_id} created as replica of {source_arn}',
    }
