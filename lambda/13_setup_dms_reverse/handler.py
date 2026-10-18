"""
Set up DMS reverse CDC replication (Aurora → RDS) for Plan 2 critical tenants.
Only invoked when rollbackPlan == "DMS_REVERSE".
"""
import boto3
import time


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_instance_id = event['sourceInstanceId']
    rollback_plan = event.get('rollbackPlan', 'KEEP_RDS')
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    if rollback_plan != 'DMS_REVERSE':
        return {
            'status': 'skipped',
            'reason': f'rollbackPlan is {rollback_plan}, not DMS_REVERSE',
        }

    dms = boto3.client('dms', region_name=region)
    rds = boto3.client('rds', region_name=region)

    replication_task_id = f'reverse-{cluster_id}'

    # Check if task already exists (idempotent)
    try:
        resp = dms.describe_replication_tasks(
            Filters=[{'Name': 'replication-task-id', 'Values': [replication_task_id]}]
        )
        if resp['ReplicationTasks']:
            task = resp['ReplicationTasks'][0]
            return {
                'status': 'exists',
                'taskArn': task['ReplicationTaskArn'],
                'taskStatus': task['Status'],
                'message': 'DMS reverse task already exists',
            }
    except Exception:
        pass

    # Get Aurora endpoint (source for reverse replication)
    aurora_resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
    aurora_endpoint = aurora_resp['DBClusters'][0]['Endpoint']
    aurora_port = aurora_resp['DBClusters'][0]['Port']

    # Get RDS endpoint (target for reverse replication)
    rds_resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
    rds_endpoint = rds_resp['DBInstances'][0]['Endpoint']['Address']
    rds_port = rds_resp['DBInstances'][0]['Endpoint']['Port']

    # Get DB credentials for DMS endpoints
    import json
    secrets = boto3.client('secretsmanager', region_name=region)
    creds = json.loads(
        secrets.get_secret_value(SecretId=f'/aurora/{cluster_id}/db-credentials')['SecretString']
    )

    # Create source endpoint (Aurora - the new primary)
    source_endpoint_id = f'src-{cluster_id}-aurora'
    try:
        src_resp = dms.create_endpoint(
            EndpointIdentifier=source_endpoint_id,
            EndpointType='source',
            EngineName='aurora-postgresql',
            ServerName=aurora_endpoint,
            Port=aurora_port,
            Username=creds['username'],
            Password=creds['password'],
            DatabaseName='appdb',
            SslMode='require',
            Tags=[
                {'Key': 'Project', 'Value': 'aurora-migration'},
                {'Key': 'Direction', 'Value': 'reverse-cdc'},
            ],
        )
        source_endpoint_arn = src_resp['Endpoint']['EndpointArn']
    except dms.exceptions.ResourceAlreadyExistsFault:
        resp = dms.describe_endpoints(
            Filters=[{'Name': 'endpoint-id', 'Values': [source_endpoint_id]}]
        )
        source_endpoint_arn = resp['Endpoints'][0]['EndpointArn']

    # Create target endpoint (RDS - the original primary, kept as fallback)
    target_endpoint_id = f'tgt-{cluster_id}-rds'
    try:
        tgt_resp = dms.create_endpoint(
            EndpointIdentifier=target_endpoint_id,
            EndpointType='target',
            EngineName='postgres',
            ServerName=rds_endpoint,
            Port=rds_port,
            Username=creds['username'],
            Password=creds['password'],
            DatabaseName='appdb',
            SslMode='require',
            Tags=[
                {'Key': 'Project', 'Value': 'aurora-migration'},
                {'Key': 'Direction', 'Value': 'reverse-cdc'},
            ],
        )
        target_endpoint_arn = tgt_resp['Endpoint']['EndpointArn']
    except dms.exceptions.ResourceAlreadyExistsFault:
        resp = dms.describe_endpoints(
            Filters=[{'Name': 'endpoint-id', 'Values': [target_endpoint_id]}]
        )
        target_endpoint_arn = resp['Endpoints'][0]['EndpointArn']

    # Find replication instance (expected to already exist in the region)
    ri_resp = dms.describe_replication_instances()
    replication_instances = [
        ri for ri in ri_resp['ReplicationInstances']
        if ri['ReplicationInstanceStatus'] == 'available'
    ]
    if not replication_instances:
        if event.get('requireDmsReverse', False):
            raise Exception(
                f'rollbackPlan=DMS_REVERSE for {cluster_id} but no available DMS replication '
                f'instance exists in {region}. Provision one or set requireDmsReverse=false.'
            )
        return {
            'status': 'skipped',
            'reason': 'no_replication_instance',
            'warning': (
                f'No DMS replication instance in {region}; reverse CDC not configured. '
                f'Source RDS {source_instance_id} is retained as the rollback path, but it '
                f'will drift from Aurora after cutover. Provision a replication instance for '
                f'continuous reverse protection.'
            ),
        }
    replication_instance_arn = replication_instances[0]['ReplicationInstanceArn']

    # Create CDC-only replication task
    task_resp = dms.create_replication_task(
        ReplicationTaskIdentifier=replication_task_id,
        SourceEndpointArn=source_endpoint_arn,
        TargetEndpointArn=target_endpoint_arn,
        ReplicationInstanceArn=replication_instance_arn,
        MigrationType='cdc',
        TableMappings='{"rules":[{"rule-type":"selection","rule-id":"1","rule-name":"all-tables","object-locator":{"schema-name":"public","table-name":"%"},"rule-action":"include"}]}',
        ReplicationTaskSettings='{"TargetMetadata":{"TargetSchema":"public"},"Logging":{"EnableLogging":true}}',
        Tags=[
            {'Key': 'Project', 'Value': 'aurora-migration'},
            {'Key': 'ClusterId', 'Value': cluster_id},
            {'Key': 'Direction', 'Value': 'reverse-cdc'},
        ],
    )

    task_arn = task_resp['ReplicationTask']['ReplicationTaskArn']

    # Start the replication task
    time.sleep(5)
    dms.start_replication_task(
        ReplicationTaskArn=task_arn,
        StartReplicationType='start-replication',
    )

    return {
        'status': 'started',
        'taskArn': task_arn,
        'taskId': replication_task_id,
        'sourceEndpoint': aurora_endpoint,
        'targetEndpoint': rds_endpoint,
        'clusterId': cluster_id,
        'message': f'DMS reverse CDC replication started: Aurora ({aurora_endpoint}) → RDS ({rds_endpoint})',
    }
