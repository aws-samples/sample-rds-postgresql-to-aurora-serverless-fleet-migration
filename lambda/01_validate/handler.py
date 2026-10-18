"""
Step 1: Validate Prerequisites
Checks that the source RDS instance is ready for migration.
"""
import boto3
import json

MIN_PG_VERSION = 14


def lambda_handler(event, context):
    region = event['region']
    source_instance_id = event['sourceInstanceId']
    
    rds = boto3.client('rds', region_name=region)
    errors = []
    warnings = []
    
    # Describe source instance
    resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
    instance = resp['DBInstances'][0]
    
    engine = instance['Engine']
    engine_version = instance['EngineVersion']
    major_version = int(engine_version.split('.')[0])
    instance_class = instance['DBInstanceClass']
    backup_retention = instance['BackupRetentionPeriod']
    instance_arn = instance['DBInstanceArn']
    
    # Check 1: Engine must be PostgreSQL
    if engine != 'postgres':
        errors.append(f'Engine is {engine}, expected postgres')
    
    # Check 2: Version >= 14
    if major_version < MIN_PG_VERSION:
        errors.append(f'PG version {engine_version} < {MIN_PG_VERSION}. Upgrade RDS first.')
    
    # Check 3: Automated backups enabled (required for read replica)
    if backup_retention == 0:
        errors.append('Automated backups are disabled. Enable with retention >= 1 day.')
    
    # Check 4: Instance must be available
    if instance['DBInstanceStatus'] != 'available':
        errors.append(f'Instance status is {instance["DBInstanceStatus"]}, expected available')
    
    # Check 5: Verify subnet group has >= 2 AZs with active subnets
    subnet_group_name = instance['DBSubnetGroup']['DBSubnetGroupName']
    sg_resp = rds.describe_db_subnet_groups(DBSubnetGroupName=subnet_group_name)
    subnets = sg_resp['DBSubnetGroups'][0]['Subnets']
    active_subnets = [s for s in subnets if s['SubnetStatus'] == 'Active']
    azs = set(s['SubnetAvailabilityZone']['Name'] for s in active_subnets)
    subnet_details = [
        {'subnetId': s['SubnetIdentifier'], 'az': s['SubnetAvailabilityZone']['Name']}
        for s in active_subnets
    ]

    if len(azs) < 2:
        errors.append(f'Subnet group {subnet_group_name} has {len(azs)} active AZ(s), need >= 2')

    # Check 5b: Verify subnets have available IP addresses (best-effort, requires EC2 VPC endpoint)
    if active_subnets:
        try:
            ec2 = boto3.client('ec2', region_name=region)
            subnet_ids = [s['SubnetIdentifier'] for s in active_subnets]
            ec2_resp = ec2.describe_subnets(SubnetIds=subnet_ids)
            for subnet in ec2_resp['Subnets']:
                available_ips = subnet['AvailableIpAddressCount']
                subnet_az = subnet['AvailabilityZone']
                if available_ips < 5:
                    warnings.append(
                        f'Subnet {subnet["SubnetId"]} in {subnet_az} has only {available_ips} available IPs'
                    )
                if available_ips == 0:
                    errors.append(
                        f'Subnet {subnet["SubnetId"]} in {subnet_az} has 0 available IPs - cannot deploy Aurora here'
                    )
        except Exception:
            warnings.append('Could not verify subnet IP availability (EC2 VPC endpoint not configured)')

    # Warnings
    if instance_class.startswith('db.t'):
        warnings.append(f'Instance class {instance_class} is burstable. Aurora Serverless v2 handles bursting natively.')
    
    if errors:
        raise Exception(f'Validation failed for {source_instance_id}: {"; ".join(errors)}')

    return {
        'status': 'passed',
        'sourceInstanceArn': instance_arn,
        'engine': engine,
        'engineVersion': engine_version,
        'instanceClass': instance_class,
        'subnetGroupName': subnet_group_name,
        'availabilityZones': list(azs),
        'subnetDetails': subnet_details,
        'backupRetention': backup_retention,
        'warnings': warnings,
    }
