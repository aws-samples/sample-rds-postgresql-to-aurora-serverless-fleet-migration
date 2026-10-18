"""
Evaluate whether the fleet should advance to the next tier.
Tier 1→2: auto-approve if 100% success.
Tier 2→3: require manual approval.
Tier 3→4: auto-approve if <2% failure rate.
"""
import os
import boto3
from boto3.dynamodb.conditions import Key


FLEET_TABLE = os.environ['FLEET_TABLE_NAME']


def lambda_handler(event, context):
    tier_num = int(event['tierNum'])
    target_region = event['targetRegion']
    failure_threshold = event.get('failureThreshold', 0.10)

    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(FLEET_TABLE)

    resp = table.query(
        IndexName='region-tier-index',
        KeyConditionExpression=Key('region').eq(target_region) & Key('tier').eq(tier_num),
    )
    tier_tenants = resp['Items']

    succeeded_count = sum(1 for t in tier_tenants if t.get('status') == 'succeeded')
    failed_count = sum(1 for t in tier_tenants if t.get('status') == 'failed')
    total_count = len(tier_tenants)
    failure_rate = failed_count / total_count if total_count > 0 else 0.0

    next_tier = tier_num + 1

    # Check if next tier has any tenants - if not, this is effectively the last tier
    next_tier_has_tenants = False
    if next_tier <= 4:
        next_resp = table.query(
            IndexName='region-tier-index',
            KeyConditionExpression=Key('region').eq(target_region) & Key('tier').eq(next_tier),
        )
        next_tier_has_tenants = len(next_resp.get('Items', [])) > 0

    is_last_tier = next_tier > 4 or not next_tier_has_tenants

    if is_last_tier:
        return {
            'tierNum': tier_num,
            'nextTierNum': None,
            'approved': True,
            'requiresApproval': False,
            'reason': f'Tier {tier_num} is the last tier with tenants. Region complete.',
            'succeededCount': succeeded_count,
            'failedCount': failed_count,
            'totalCount': total_count,
            'failureRate': round(failure_rate, 4),
        }

    approved = False
    requires_approval = False
    reason = ''

    if tier_num == 1:
        approved = failure_rate == 0.0
        reason = (
            f'Tier 1 complete: {succeeded_count}/{total_count} succeeded '
            f'({100*(1-failure_rate):.1f}%). '
            f'{"Auto-approved." if approved else "Blocked - canary tier must be 100%."}'
        )

    elif tier_num == 2:
        requires_approval = True
        approved = failure_rate < 0.05
        reason = (
            f'Tier 2 complete: {succeeded_count}/{total_count} succeeded, '
            f'{failed_count} failed ({failure_rate*100:.1f}% failure rate). '
            f'{"Requires manual approval to proceed to Tier 3." if approved else "Failure rate too high - manual review required."}'
        )

    elif tier_num == 3:
        approved = failure_rate < 0.02
        reason = (
            f'Tier 3 complete: {succeeded_count}/{total_count} succeeded, '
            f'{failed_count} failed ({failure_rate*100:.1f}% failure rate). '
            f'{"Auto-approved for Tier 4." if approved else "Blocked - failure rate exceeds 2%."}'
        )

    else:
        approved = failure_rate < failure_threshold
        reason = f'Tier {tier_num}: {failure_rate*100:.1f}% failure rate.'

    return {
        'tierNum': tier_num,
        'nextTierNum': next_tier,
        'approved': approved,
        'requiresApproval': requires_approval,
        'reason': reason,
        'succeededCount': succeeded_count,
        'failedCount': failed_count,
        'totalCount': total_count,
        'failureRate': round(failure_rate, 4),
    }
