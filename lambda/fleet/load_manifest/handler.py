"""
Load the fleet manifest from DynamoDB for a target region.
Groups tenants by tier, chunks into batches, and validates no duplicates are running.
"""
import os
import json
import boto3
from boto3.dynamodb.conditions import Key


FLEET_TABLE = os.environ['FLEET_TABLE_NAME']
DEFAULT_TIER_CONCURRENCY = {'1': 1, '2': 5, '3': 10, '4': 5}


def lambda_handler(event, context):
    target_region = event['targetRegion']
    tier_concurrency = event.get('tierConcurrency', DEFAULT_TIER_CONCURRENCY)
    dry_run = event.get('dryRun', False)

    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(FLEET_TABLE)

    resp = table.query(
        IndexName='region-tier-index',
        KeyConditionExpression=Key('region').eq(target_region),
        ScanIndexForward=True,
    )
    items = resp['Items']
    while resp.get('LastEvaluatedKey'):
        resp = table.query(
            IndexName='region-tier-index',
            KeyConditionExpression=Key('region').eq(target_region),
            ScanIndexForward=True,
            ExclusiveStartKey=resp['LastEvaluatedKey'],
        )
        items.extend(resp['Items'])

    running = [t for t in items if t.get('status') == 'running']
    if running and not dry_run:
        raise RuntimeError(
            f"{len(running)} tenants already running in {target_region}: "
            f"{[t['clusterId'] for t in running[:5]]}. Aborting to prevent duplicates."
        )

    skip_statuses = {'succeeded', 'rolled_back', 'skipped'}
    actionable = [t for t in items if t.get('status', 'pending') not in skip_statuses]

    tiers_map = {}
    for tenant in actionable:
        tier = int(tenant.get('tier', 3))
        tiers_map.setdefault(tier, []).append(tenant)

    tiers = []
    for tier_num in sorted(tiers_map.keys()):
        tenants = tiers_map[tier_num]
        concurrency = int(tier_concurrency.get(str(tier_num), 5))
        batches = [tenants[i:i + concurrency] for i in range(0, len(tenants), concurrency)]
        tiers.append({
            'tierNum': tier_num,
            'tierConcurrency': concurrency,
            'batches': batches,
            'tenantCount': len(tenants),
        })

    tenants_by_tier = {str(t['tierNum']): t['tenantCount'] for t in tiers}

    return {
        'tiers': tiers,
        'regionConfig': {
            'targetRegion': target_region,
            'totalTenants': len(actionable),
            'totalInManifest': len(items),
            'skipped': len(items) - len(actionable),
            'tenantsByTier': tenants_by_tier,
            'dryRun': dry_run,
        },
    }
