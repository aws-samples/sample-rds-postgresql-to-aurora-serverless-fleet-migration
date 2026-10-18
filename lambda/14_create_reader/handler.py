"""
Create a second db.serverless reader instance for Multi-AZ Aurora clusters.
Only invoked when multiAZ == true.
Must run AFTER promotion - AWS disallows adding readers while replicating from RDS.
"""
import boto3
import time


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    multi_az = event.get('multiAZ', False)
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    if not multi_az:
        return {
            'status': 'skipped',
            'reason': 'multiAZ is false - single-AZ deployment',
        }

    rds = boto3.client('rds', region_name=region)
    reader_instance_id = f'{aurora_cluster_id}-instance-2'

    # Check if already exists (idempotent)
    try:
        existing = rds.describe_db_instances(DBInstanceIdentifier=reader_instance_id)
        if existing['DBInstances']:
            inst = existing['DBInstances'][0]
            return {
                'status': 'exists',
                'readerInstanceId': reader_instance_id,
                'instanceStatus': inst['DBInstanceStatus'],
                'availabilityZone': inst.get('AvailabilityZone', ''),
                'message': 'Reader instance already exists (resuming)',
            }
    except rds.exceptions.DBInstanceNotFoundFault:
        pass

    # Get validated AZs from upstream validate step (primary source)
    validate_azs = event.get('validateResult', {}).get('availabilityZones', [])

    # Get writer AZ to pick a different one for the reader
    writer_instance_id = f'{aurora_cluster_id}-instance-1'
    writer_az = None
    try:
        writer_resp = rds.describe_db_instances(DBInstanceIdentifier=writer_instance_id)
        writer_az = writer_resp['DBInstances'][0]['AvailabilityZone']
    except Exception:
        pass

    # Fallback: query subnet group directly if validate result not available
    subnet_azs = validate_azs
    if not subnet_azs:
        try:
            cluster_resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
            cluster = cluster_resp['DBClusters'][0]
            subnet_group_name = cluster.get('DBSubnetGroup', '')
            if subnet_group_name:
                sg_resp = rds.describe_db_subnet_groups(DBSubnetGroupName=subnet_group_name)
                subnets = sg_resp['DBSubnetGroups'][0]['Subnets']
                subnet_azs = [s['SubnetAvailabilityZone']['Name'] for s in subnets if s['SubnetStatus'] == 'Active']
        except Exception:
            pass

    # Create reader instance in a different AZ
    params = {
        'DBInstanceIdentifier': reader_instance_id,
        'DBClusterIdentifier': aurora_cluster_id,
        'DBInstanceClass': 'db.serverless',
        'Engine': 'aurora-postgresql',
        'PromotionTier': 1,
        'Tags': [
            {'Key': 'Project', 'Value': 'aurora-migration'},
            {'Key': 'MigrationClusterId', 'Value': cluster_id},
            {'Key': 'Role', 'Value': 'reader'},
        ],
    }

    if writer_az and subnet_azs:
        alt_azs = [az for az in subnet_azs if az != writer_az]
        if alt_azs:
            params['AvailabilityZone'] = alt_azs[0]
        else:
            # All subnets in same AZ as writer - let AWS pick
            pass

    # Retry up to 5 times - AWS may take minutes to clear replication flag after promotion
    last_error = None
    for attempt in range(5):
        try:
            response = rds.create_db_instance(**params)
            return {
                'status': 'created',
                'readerInstanceId': reader_instance_id,
                'instanceStatus': response['DBInstance']['DBInstanceStatus'],
                'availabilityZone': params.get('AvailabilityZone', 'auto'),
                'attempt': attempt + 1,
                'message': f'Reader instance {reader_instance_id} created for Multi-AZ',
            }
        except Exception as e:
            last_error = str(e)
            if 'already replicating' in last_error and attempt < 4:
                time.sleep(60)
                continue
            break

    raise Exception(f'Failed to create reader instance {reader_instance_id} after 5 attempts: {last_error}')
