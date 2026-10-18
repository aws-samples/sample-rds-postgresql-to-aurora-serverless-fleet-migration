#!/usr/bin/env python3
"""
Seed the DynamoDB fleet manifest table from a JSON manifest file.
Usage: python3 scripts/seed_manifest.py [manifest_file] [--region us-west-2] [--reset]
"""
import argparse
import json
import sys
import boto3
from decimal import Decimal


def json_to_dynamodb(obj):
    """Convert JSON floats/ints to Decimal for DynamoDB."""
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, int):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: json_to_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [json_to_dynamodb(i) for i in obj]
    return obj


def main():
    parser = argparse.ArgumentParser(description='Seed fleet manifest into DynamoDB')
    parser.add_argument('manifest', nargs='?', default='config/fleet-manifest.json')
    parser.add_argument('--region', default='us-west-2')
    parser.add_argument('--table', default='aurora-fleet-manifest')
    parser.add_argument('--reset', action='store_true', help='Reset status to pending for all items')
    args = parser.parse_args()

    with open(args.manifest) as f:
        tenants = json.load(f)

    dynamodb = boto3.resource('dynamodb', region_name=args.region)
    table = dynamodb.Table(args.table)

    with table.batch_writer() as batch:
        for tenant in tenants:
            item = json_to_dynamodb(tenant)
            if args.reset:
                item['status'] = 'pending'
                for key in ['executionArn', 'startedAt', 'completedAt', 'error', 'batchId']:
                    item.pop(key, None)
            batch.put_item(Item=item)

    print(f'Seeded {len(tenants)} tenants into {args.table} (region: {args.region})')
    for t in tenants:
        print(f"  Tier {t['tier']}: {t['clusterId']} ({t.get('status', 'pending')})")


if __name__ == '__main__':
    main()
