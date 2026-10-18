#!/usr/bin/env node
import * as cdk from 'aws-cdk-lib';
import { MigrationPipelineStack } from '../lib/migration-pipeline-stack';
import { FleetControllerStack } from '../lib/fleet-controller-stack';

const app = new cdk.App();

const notificationEmail = app.node.tryGetContext('notificationEmail') || 'admin@example.com';
const vpcId = app.node.tryGetContext('vpcId');
const vpcCidr = app.node.tryGetContext('vpcCidr');
const privateSubnetIds = app.node.tryGetContext('privateSubnetIds');
// Optional: raise the replication-sync poll ceiling for very large sources.
// Defaults to 4 hours (covers ~1 TB). e.g. --context maxLagWaitSeconds=28800
const maxLagWaitSecondsCtx = app.node.tryGetContext('maxLagWaitSeconds');
const maxLagWaitSeconds = maxLagWaitSecondsCtx ? Number(maxLagWaitSecondsCtx) : undefined;

if (maxLagWaitSeconds !== undefined && !Number.isFinite(maxLagWaitSeconds)) {
  throw new Error(`maxLagWaitSeconds must be a number (seconds), got: ${maxLagWaitSecondsCtx}`);
}

new MigrationPipelineStack(app, 'AuroraMigrationPipeline', {
  env: {
    account: process.env.CDK_DEFAULT_ACCOUNT,
    region: process.env.CDK_DEFAULT_REGION || 'us-west-2',
  },
  notificationEmail,
  vpcId,
  vpcCidr,
  privateSubnetIds,
  maxLagWaitSeconds,
  description: 'RDS → Aurora Serverless v2 Migration Pipeline',
});

new FleetControllerStack(app, 'AuroraFleetController', {
  env: {
    account: process.env.CDK_DEFAULT_ACCOUNT,
    region: process.env.CDK_DEFAULT_REGION || 'us-west-2',
  },
  notificationEmail,
  description: 'Aurora Fleet Controller - Region-first migration orchestrator',
});

app.synth();
