import * as cdk from 'aws-cdk-lib';
import * as sfn from 'aws-cdk-lib/aws-stepfunctions';
import * as tasks from 'aws-cdk-lib/aws-stepfunctions-tasks';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as subs from 'aws-cdk-lib/aws-sns-subscriptions';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Construct } from 'constructs';

export interface MigrationPipelineStackProps extends cdk.StackProps {
  notificationEmail: string;
  vpcId?: string;
  vpcCidr?: string;
  privateSubnetIds?: string;
  /**
   * Total time budget (seconds) the CheckReplicationLag poll loop will wait for
   * the Aurora read replica to finish building before failing the migration.
   * Defaults to 4 hours, which covers a ~1 TB source. Raise for materially
   * larger or write-heavy sources: --context maxLagWaitSeconds=28800
   */
  maxLagWaitSeconds?: number;
}

/**
 * RDS → Aurora Serverless v2 Migration Pipeline
 *
 * Single-stack deployment. The target region for each migration is specified
 * at execution time via the state machine input:
 *
 * {
 *   "clusterId": "tenant-prod",
 *   "region": "us-east-1",
 *   "sourceInstanceId": "tenant-prod-rds",
 *   "targetEngineVersion": "15.13",
 *   "minACU": 2,
 *   "maxACU": 24,
 *   "subnetGroupName": "aurora-subnet-group",
 *   "securityGroupIds": ["sg-xxxxx"],
 *   "healthCheckUrl": "https://tenant.example.com/health",
 *   "autoApprove": false
 * }
 */
export class MigrationPipelineStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props: MigrationPipelineStackProps) {
    super(scope, id, props);

    const account = this.account;

    // ========================================================================
    // VPC - Lambdas run in private subnets (no public internet access)
    // ========================================================================
    const subnetIds = props.privateSubnetIds
      ? props.privateSubnetIds.split(',').map(s => s.trim())
      : [];

    const region = this.region;
    const vpc = props.vpcId && subnetIds.length > 0
      ? ec2.Vpc.fromVpcAttributes(this, 'Vpc', {
          vpcId: props.vpcId,
          vpcCidrBlock: props.vpcCidr || '172.31.0.0/16',
          availabilityZones: subnetIds.map((_, i) => `${region}${'abcdef'[i]}`),
          privateSubnetIds: subnetIds,
        })
      : new ec2.Vpc(this, 'MigrationVpc', {
          maxAzs: 2,
          natGateways: 0,
          subnetConfiguration: [
            {
              name: 'Private',
              subnetType: ec2.SubnetType.PRIVATE_ISOLATED,
            },
          ],
        });

    const privateSubnets = subnetIds.length > 0
      ? subnetIds.map((subnetId, i) =>
          ec2.Subnet.fromSubnetId(this, `ImportedSubnet${i}`, subnetId)
        )
      : vpc.isolatedSubnets.length > 0
        ? vpc.isolatedSubnets
        : vpc.privateSubnets;

    const lambdaSg = new ec2.SecurityGroup(this, 'LambdaSG', {
      vpc,
      description: 'Security group for migration Lambda functions',
      allowAllOutbound: false,
    });
    lambdaSg.addEgressRule(ec2.Peer.ipv4(vpc.vpcCidrBlock), ec2.Port.tcp(443), 'HTTPS to VPC endpoints');
    lambdaSg.addEgressRule(ec2.Peer.ipv4(vpc.vpcCidrBlock), ec2.Port.tcp(5432), 'PostgreSQL to RDS/Aurora');

    // ========================================================================
    // VPC Endpoints - allow Lambdas to reach AWS services without internet
    // ========================================================================
    const endpointSg = new ec2.SecurityGroup(this, 'VpcEndpointSG', {
      vpc,
      description: 'Security group for VPC endpoints',
      allowAllOutbound: false,
    });
    endpointSg.addIngressRule(lambdaSg, ec2.Port.tcp(443), 'HTTPS from Lambda');

    const endpointSubnets: ec2.SubnetSelection = { subnets: privateSubnets as ec2.ISubnet[] };

    new ec2.InterfaceVpcEndpoint(this, 'RdsEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.RDS,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    new ec2.InterfaceVpcEndpoint(this, 'SsmEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.SSM,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    new ec2.InterfaceVpcEndpoint(this, 'SnsEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.SNS,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    new ec2.InterfaceVpcEndpoint(this, 'CloudWatchEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.CLOUDWATCH_MONITORING,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    new ec2.InterfaceVpcEndpoint(this, 'StepFunctionsEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.STEP_FUNCTIONS,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    new ec2.InterfaceVpcEndpoint(this, 'SecretsManagerEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.SECRETS_MANAGER,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    new ec2.InterfaceVpcEndpoint(this, 'StsEndpoint', {
      vpc,
      service: ec2.InterfaceVpcEndpointAwsService.STS,
      securityGroups: [endpointSg],
      subnets: endpointSubnets,
      privateDnsEnabled: true,
    });

    // ========================================================================
    // SNS Topics
    // ========================================================================
    const successTopic = new sns.Topic(this, 'SuccessTopic', {
      topicName: 'aurora-migration-success',
    });
    successTopic.addSubscription(new subs.EmailSubscription(props.notificationEmail));

    const failureTopic = new sns.Topic(this, 'FailureTopic', {
      topicName: 'aurora-migration-failure',
    });
    failureTopic.addSubscription(new subs.EmailSubscription(props.notificationEmail));

    const approvalTopic = new sns.Topic(this, 'ApprovalTopic', {
      topicName: 'aurora-migration-approval',
    });
    approvalTopic.addSubscription(new subs.EmailSubscription(props.notificationEmail));

    // ========================================================================
    // IAM Roles - separated by concern
    // ========================================================================
    const readOnlyLambdaRole = new iam.Role(this, 'ReadOnlyLambdaRole', {
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AWSLambdaVPCAccessExecutionRole'),
      ],
    });

    readOnlyLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'RDSDescribe',
      actions: [
        'rds:DescribeDBClusters',
        'rds:DescribeDBInstances',
        'rds:DescribeDBSubnetGroups',
        'rds:ListTagsForResource',
      ],
      resources: [`arn:aws:rds:*:${account}:db:*`, `arn:aws:rds:*:${account}:cluster:*`, `arn:aws:rds:*:${account}:subgrp:*`],
    }));

    readOnlyLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'CloudWatchRead',
      actions: ['cloudwatch:GetMetricData', 'cloudwatch:GetMetricStatistics'],
      resources: ['*'],
    }));

    readOnlyLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'SSMRead',
      actions: ['ssm:GetParameter', 'ssm:GetParametersByPath'],
      resources: [`arn:aws:ssm:*:${account}:parameter/aurora/*`],
    }));

    readOnlyLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'EC2DescribeSubnets',
      actions: ['ec2:DescribeSubnets'],
      resources: ['*'],
    }));

    const mutateLambdaRole = new iam.Role(this, 'MutateLambdaRole', {
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AWSLambdaVPCAccessExecutionRole'),
      ],
    });

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'RDSMutate',
      actions: [
        'rds:CreateDBCluster',
        'rds:CreateDBInstance',
        'rds:ModifyDBCluster',
        'rds:ModifyDBInstance',
        'rds:PromoteReadReplicaDBCluster',
        'rds:DescribeDBClusters',
        'rds:DescribeDBInstances',
        'rds:DescribeDBSubnetGroups',
        'rds:AddTagsToResource',
        'rds:ListTagsForResource',
        'rds:CreateDBClusterSnapshot',
      ],
      resources: [
        `arn:aws:rds:*:${account}:db:*`,
        `arn:aws:rds:*:${account}:cluster:*`,
        `arn:aws:rds:*:${account}:subgrp:*`,
        `arn:aws:rds:*:${account}:cluster-pg:*`,
        `arn:aws:rds:*:${account}:pg:*`,
        `arn:aws:rds:*:${account}:cluster-snapshot:*`,
      ],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'SSMWrite',
      actions: ['ssm:GetParameter', 'ssm:PutParameter', 'ssm:GetParametersByPath'],
      resources: [`arn:aws:ssm:*:${account}:parameter/aurora/*`],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'CloudWatchRead',
      actions: ['cloudwatch:GetMetricData', 'cloudwatch:GetMetricStatistics'],
      resources: ['*'],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'SNSPublish',
      actions: ['sns:Publish'],
      resources: [successTopic.topicArn, failureTopic.topicArn, approvalTopic.topicArn],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'EC2Describe',
      actions: ['ec2:DescribeSecurityGroups', 'ec2:DescribeSubnets', 'ec2:DescribeVpcs'],
      resources: ['*'],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'SecretsManagerRead',
      actions: ['secretsmanager:GetSecretValue'],
      resources: [`arn:aws:secretsmanager:*:${account}:secret:/aurora/*`],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'RDSParameterGroups',
      actions: [
        'rds:CreateDBClusterParameterGroup',
        'rds:ModifyDBClusterParameterGroup',
        'rds:DescribeDBClusterParameterGroups',
        'rds:DescribeDBClusterParameters',
        'rds:DescribeDBParameters',
        'rds:DeleteDBClusterParameterGroup',
        'rds:CreateDBSnapshot',
        'rds:DescribeDBSnapshots',
        'rds:DeleteDBInstance',
      ],
      resources: ['*'],
    }));

    mutateLambdaRole.addToPolicy(new iam.PolicyStatement({
      sid: 'DMSAccess',
      actions: [
        'dms:CreateEndpoint',
        'dms:CreateReplicationTask',
        'dms:StartReplicationTask',
        'dms:DescribeReplicationTasks',
        'dms:DescribeReplicationInstances',
        'dms:DescribeEndpoints',
      ],
      resources: ['*'],
    }));

    // ========================================================================
    // Lambda Layer - psycopg2 for PostgreSQL connectivity
    // ========================================================================
    const psycopg2Layer = new lambda.LayerVersion(this, 'Psycopg2Layer', {
      code: lambda.Code.fromAsset('layers/psycopg2'),
      compatibleRuntimes: [lambda.Runtime.PYTHON_3_12],
      description: 'psycopg2-binary for PostgreSQL connectivity',
    });

    // ========================================================================
    // Lambda Functions
    // ========================================================================
    const commonProps = {
      runtime: lambda.Runtime.PYTHON_3_12,
      timeout: cdk.Duration.minutes(5),
      memorySize: 256,
      vpc,
      vpcSubnets: endpointSubnets,
      securityGroups: [lambdaSg],
      layers: [psycopg2Layer],
      environment: {
        SUCCESS_TOPIC_ARN: successTopic.topicArn,
        FAILURE_TOPIC_ARN: failureTopic.topicArn,
      },
    };

    const validateFn = new lambda.Function(this, 'ValidateFn', {
      ...commonProps,
      functionName: 'aurora-migrate-validate',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/01_validate'),
      role: readOnlyLambdaRole,
      description: 'Validates RDS PG version, backups, extensions, connectivity',
    });

    const createReplicaFn = new lambda.Function(this, 'CreateReplicaFn', {
      ...commonProps,
      functionName: 'aurora-migrate-create-replica',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/02_create_replica'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(10),
      description: 'Creates Aurora cluster as read replica of RDS source',
    });

    const addInstanceFn = new lambda.Function(this, 'AddInstanceFn', {
      ...commonProps,
      functionName: 'aurora-migrate-add-instance',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/03_add_instance'),
      role: mutateLambdaRole,
      description: 'Adds db.serverless instance to Aurora cluster',
    });

    // Replication-sync poll. Uses an adaptive escalating backoff (60s → 120s →
    // 300s) bounded by a total time budget rather than a fixed poll count, so a
    // large source (1 TB+) whose replica build outlasts a flat 30-minute window
    // is not hard-failed mid-build. MAX_TOTAL_WAIT_SECONDS raises the ceiling
    // without a code change. See lambda/04_check_lag/handler.py.
    const checkLagFn = new lambda.Function(this, 'CheckLagFn', {
      ...commonProps,
      functionName: 'aurora-migrate-check-lag',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/04_check_lag'),
      role: readOnlyLambdaRole,
      environment: {
        ...commonProps.environment,
        MAX_TOTAL_WAIT_SECONDS: String(props.maxLagWaitSeconds ?? 4 * 60 * 60),
      },
      description: 'Polls Aurora cluster replication status until synced (adaptive backoff)',
    });

    const preCutoverFn = new lambda.Function(this, 'PreCutoverFn', {
      ...commonProps,
      functionName: 'aurora-migrate-pre-cutover',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/05_pre_cutover'),
      role: readOnlyLambdaRole,
      description: 'Validates Aurora cluster is healthy before promotion',
    });

    const promoteFn = new lambda.Function(this, 'PromoteFn', {
      ...commonProps,
      functionName: 'aurora-migrate-promote',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/06_promote'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(10),
      description: 'Promotes Aurora read replica to standalone cluster',
    });

    const updateEndpointFn = new lambda.Function(this, 'UpdateEndpointFn', {
      ...commonProps,
      functionName: 'aurora-migrate-update-endpoint',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/07_update_endpoint'),
      role: mutateLambdaRole,
      description: 'Updates SSM Parameter Store with new Aurora endpoint',
    });

    const healthCheckFn = new lambda.Function(this, 'HealthCheckFn', {
      ...commonProps,
      functionName: 'aurora-migrate-health-check',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/08_health_check'),
      role: readOnlyLambdaRole,
      description: 'Validates application health post-migration',
    });

    const rollbackFn = new lambda.Function(this, 'RollbackFn', {
      ...commonProps,
      functionName: 'aurora-migrate-rollback',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/09_rollback'),
      role: mutateLambdaRole,
      description: 'Reverts application endpoint to original RDS instance',
    });

    const resetSequencesFn = new lambda.Function(this, 'ResetSequencesFn', {
      ...commonProps,
      functionName: 'aurora-migrate-reset-sequences',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/10_reset_sequences'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(10),
      description: 'Resets sequences after promotion to prevent duplicate key errors',
    });

    const migrateParamsFn = new lambda.Function(this, 'MigrateParamsFn', {
      ...commonProps,
      functionName: 'aurora-migrate-params',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/11_migrate_params'),
      role: mutateLambdaRole,
      description: 'Migrates custom RDS parameter group to Aurora-compatible format',
    });

    const drainConnectionsFn = new lambda.Function(this, 'DrainConnectionsFn', {
      ...commonProps,
      functionName: 'aurora-migrate-drain',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/12_drain_connections'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(2),
      description: 'Drains active DB connections before cutover promotion',
    });

    const setupDmsReverseFn = new lambda.Function(this, 'SetupDmsReverseFn', {
      ...commonProps,
      functionName: 'aurora-migrate-setup-dms',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/13_setup_dms_reverse'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(10),
      description: 'Sets up DMS reverse CDC for Plan 2 critical tenants',
    });

    const createReaderFn = new lambda.Function(this, 'CreateReaderFn', {
      ...commonProps,
      functionName: 'aurora-migrate-create-reader',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/14_create_reader'),
      role: mutateLambdaRole,
      description: 'Creates Multi-AZ reader instance in alternate AZ',
    });

    const warmupClusterFn = new lambda.Function(this, 'WarmupClusterFn', {
      ...commonProps,
      functionName: 'aurora-migrate-warmup',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/15_warmup_cluster'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(5),
      description: 'Warms Aurora Serverless v2 ACUs before routing traffic',
    });

    const cleanupRdsFn = new lambda.Function(this, 'CleanupRdsFn', {
      ...commonProps,
      functionName: 'aurora-migrate-cleanup',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/16_cleanup_rds'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(15),
      description: 'Deletes original RDS after rollback window (final snapshot first)',
    });

    // ========================================================================
    // Step Functions State Machine - Full Enhanced Pipeline
    // ========================================================================

    // --- Task definitions ---
    const validateTask = new tasks.LambdaInvoke(this, 'Validate', {
      lambdaFunction: validateFn,
      resultPath: '$.validateResult',
      payloadResponseOnly: true,
    });

    const migrateParamsTask = new tasks.LambdaInvoke(this, 'MigrateParameterGroup', {
      lambdaFunction: migrateParamsFn,
      resultPath: '$.migrateParamsResult',
      payloadResponseOnly: true,
    });

    const createReplicaTask = new tasks.LambdaInvoke(this, 'CreateAuroraReplica', {
      lambdaFunction: createReplicaFn,
      resultPath: '$.replicaResult',
      payloadResponseOnly: true,
    });

    const addInstanceTask = new tasks.LambdaInvoke(this, 'AddServerlessInstance', {
      lambdaFunction: addInstanceFn,
      resultPath: '$.instanceResult',
      payloadResponseOnly: true,
    });

    const checkLagTask = new tasks.LambdaInvoke(this, 'CheckReplicationLag', {
      lambdaFunction: checkLagFn,
      resultPath: '$.lagResult',
      payloadResponseOnly: true,
    });

    // Adaptive lag-poll interval: the CheckReplicationLag Lambda returns
    // `nextWaitSeconds` (escalating backoff - 60s early, then 120s, then 300s)
    // and we wait that long before the next poll, rather than a fixed interval.
    // This keeps small tenants fast while letting a 1 TB+ replica build poll
    // sparsely instead of burning thousands of invocations. Reached only on the
    // `syncing` branch of IsSynced, which always populates nextWaitSeconds.
    // See lambda/04_check_lag/handler.py for the schedule and ceiling.
    const waitForSync = new sfn.Wait(this, 'WaitForSync', {
      time: sfn.WaitTime.secondsPath('$.lagResult.nextWaitSeconds'),
    });

    const waitAfterPromote = new sfn.Wait(this, 'WaitAfterPromote', {
      time: sfn.WaitTime.duration(cdk.Duration.seconds(45)),
    });

    const preCutoverTask = new tasks.LambdaInvoke(this, 'PreCutoverValidation', {
      lambdaFunction: preCutoverFn,
      resultPath: '$.preCutoverResult',
      payloadResponseOnly: true,
    });

    const createReaderTask = new tasks.LambdaInvoke(this, 'CreateReaderInstance', {
      lambdaFunction: createReaderFn,
      resultPath: '$.createReaderResult',
      payloadResponseOnly: true,
    });

    const drainConnectionsTask = new tasks.LambdaInvoke(this, 'DrainConnections', {
      lambdaFunction: drainConnectionsFn,
      resultPath: '$.drainResult',
      payloadResponseOnly: true,
    });

    // WAL/LSN gate: block promotion until the replica has replayed the source's
    // current WAL position. Runs after DrainConnections so the source LSN is stable.
    const walLsnGateFn = new lambda.Function(this, 'WalLsnGateFn', {
      ...commonProps,
      functionName: 'aurora-migrate-wal-lsn-gate',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/17_wal_lsn_gate'),
      role: mutateLambdaRole,
      timeout: cdk.Duration.minutes(10),
      description: 'Blocks promotion until the replica has replayed the source WAL position',
    });

    const finalLagCheckTask = new tasks.LambdaInvoke(this, 'FinalLagCheck', {
      lambdaFunction: walLsnGateFn,
      resultPath: '$.finalLagResult',
      payloadResponseOnly: true,
    });

    const promoteTask = new tasks.LambdaInvoke(this, 'PromoteCluster', {
      lambdaFunction: promoteFn,
      resultPath: '$.promoteResult',
      payloadResponseOnly: true,
    });

    const resetSequencesTask = new tasks.LambdaInvoke(this, 'ResetSequences', {
      lambdaFunction: resetSequencesFn,
      resultPath: '$.resetSeqResult',
      payloadResponseOnly: true,
    });

    const updateEndpointTask = new tasks.LambdaInvoke(this, 'UpdateEndpoint', {
      lambdaFunction: updateEndpointFn,
      resultPath: '$.endpointResult',
      payloadResponseOnly: true,
    });

    const setupDmsReverseTask = new tasks.LambdaInvoke(this, 'SetupDMSReverse', {
      lambdaFunction: setupDmsReverseFn,
      resultPath: '$.dmsResult',
      payloadResponseOnly: true,
    });

    const warmupClusterTask = new tasks.LambdaInvoke(this, 'WarmupCluster', {
      lambdaFunction: warmupClusterFn,
      resultPath: '$.warmupResult',
      payloadResponseOnly: true,
    });

    const healthCheckTask = new tasks.LambdaInvoke(this, 'PostCutoverHealthCheck', {
      lambdaFunction: healthCheckFn,
      resultPath: '$.healthResult',
      payloadResponseOnly: true,
    });

    const rollbackTask = new tasks.LambdaInvoke(this, 'Rollback', {
      lambdaFunction: rollbackFn,
      resultPath: '$.rollbackResult',
      payloadResponseOnly: true,
    });

    // --- Health Check Loop (configurable via input "healthCheckCount") ---
    // maxChecks is read from the execution input `healthCheckCount` (default 3).
    // Example: pass healthCheckCount=120 for ~2-hour monitoring at 60s intervals.
    const MAX_CONSECUTIVE_FAILURES = 2;

    const initHealthCounter = new sfn.Pass(this, 'InitHealthCounter', {
      resultPath: '$.healthLoop',
      result: sfn.Result.fromObject({ checksRun: 0, consecutiveFailures: 0 }),
    });

    // Resolve maxChecks from input (default 3) without failing when it is absent.
    const setMaxChecksFromInput = new sfn.Pass(this, 'SetMaxChecksFromInput', {
      inputPath: '$.healthCheckCount',
      resultPath: '$.healthLoop.maxChecks',
    });
    const setMaxChecksDefault = new sfn.Pass(this, 'SetMaxChecksDefault', {
      result: sfn.Result.fromNumber(3),
      resultPath: '$.healthLoop.maxChecks',
    });
    const resolveMaxChecks = new sfn.Choice(this, 'ResolveMaxChecks')
      .when(sfn.Condition.isPresent('$.healthCheckCount'), setMaxChecksFromInput)
      .otherwise(setMaxChecksDefault);

    const waitBetweenChecks = new sfn.Wait(this, 'WaitBetweenHealthChecks', {
      time: sfn.WaitTime.duration(cdk.Duration.seconds(60)),
    });

    // After each health check, update counters: reset the streak on a pass,
    // increment it on a fail. Both branches advance checksRun by one.
    const resetFailures = new sfn.Pass(this, 'ResetHealthFailures', {
      resultPath: '$.healthLoop',
      parameters: {
        'checksRun.$': 'States.MathAdd($.healthLoop.checksRun, 1)',
        'maxChecks.$': '$.healthLoop.maxChecks',
        'consecutiveFailures': 0,
      },
    });
    const incrementFailures = new sfn.Pass(this, 'IncrementHealthFailures', {
      resultPath: '$.healthLoop',
      parameters: {
        'checksRun.$': 'States.MathAdd($.healthLoop.checksRun, 1)',
        'maxChecks.$': '$.healthLoop.maxChecks',
        'consecutiveFailures.$': 'States.MathAdd($.healthLoop.consecutiveFailures, 1)',
      },
    });
    const recordHealth = new sfn.Choice(this, 'RecordHealthResult')
      .when(sfn.Condition.booleanEquals('$.healthResult.passed', true), resetFailures)
      .otherwise(incrementFailures);

    const healthLoopComplete = new sfn.Pass(this, 'HealthLoopComplete', {
      resultPath: sfn.JsonPath.DISCARD,
    });

    const evaluateHealth = new sfn.Choice(this, 'EvaluateHealthResult')
      .when(
        sfn.Condition.numberGreaterThanEquals('$.healthLoop.consecutiveFailures', MAX_CONSECUTIVE_FAILURES),
        rollbackTask,
      )
      .when(
        sfn.Condition.numberGreaterThanEqualsJsonPath('$.healthLoop.checksRun', '$.healthLoop.maxChecks'),
        healthLoopComplete,
      )
      .otherwise(waitBetweenChecks);

    // --- Notifications ---
    const notifySuccess = new tasks.SnsPublish(this, 'NotifySuccess', {
      topic: successTopic,
      message: sfn.TaskInput.fromJsonPathAt(
        "States.Format('Migration SUCCESS: {} in {}. Aurora endpoint: {}', $.clusterId, $.region, $.endpointResult.auroraEndpoint)"
      ),
      subject: 'Aurora Migration Success',
      resultPath: sfn.JsonPath.DISCARD,
    });

    const notifyFailure = new tasks.SnsPublish(this, 'NotifyFailure', {
      topic: failureTopic,
      message: sfn.TaskInput.fromJsonPathAt(
        "States.Format('Migration FAILED: {} in {}. Check Step Functions execution for details.', $.clusterId, $.region)"
      ),
      subject: 'Aurora Migration FAILED',
      resultPath: sfn.JsonPath.DISCARD,
    });

    const notifyRollback = new tasks.SnsPublish(this, 'NotifyRollback', {
      topic: failureTopic,
      message: sfn.TaskInput.fromJsonPathAt(
        "States.Format('ROLLBACK EXECUTED: {} in {}. App reverted to RDS: {}', $.clusterId, $.region, $.sourceInstanceId)"
      ),
      subject: 'Aurora Migration ROLLBACK',
      resultPath: sfn.JsonPath.DISCARD,
    });

    // --- Approval gate using callback token pattern ---
    const approvalGate = new sfn.CustomState(this, 'WaitForApproval', {
      stateJson: {
        Type: 'Task',
        Resource: 'arn:aws:states:::sns:publish.waitForTaskToken',
        Parameters: {
          TopicArn: approvalTopic.topicArn,
          'Message.$': "States.Format('Migration ready for cutover: {} in {}. Approve by sending task token: {}', $.clusterId, $.region, $$.Task.Token)",
          Subject: 'Aurora Migration - Approval Required',
        },
        ResultPath: '$.approvalResult',
        TimeoutSeconds: 86400,
      },
    });

    // --- Choice states ---
    const isSynced = new sfn.Choice(this, 'IsSynced')
      .when(sfn.Condition.stringEquals('$.lagResult.status', 'synced'), preCutoverTask)
      .when(sfn.Condition.stringEquals('$.lagResult.status', 'error'), notifyFailure)
      .otherwise(waitForSync);

    const isAutoApprove = new sfn.Choice(this, 'IsAutoApprove')
      .when(sfn.Condition.booleanEquals('$.autoApprove', true), drainConnectionsTask)
      .otherwise(approvalGate);

    // --- Wire the full chain ---
    // Phase 1: Pre-flight
    validateTask.next(migrateParamsTask);
    migrateParamsTask.next(createReplicaTask);

    // Phase 2: Replica creation + sync
    createReplicaTask.next(addInstanceTask);
    addInstanceTask.next(checkLagTask);
    checkLagTask.next(isSynced);
    waitForSync.next(checkLagTask);

    // Phase 3: Pre-cutover + approval gate
    preCutoverTask.next(isAutoApprove);
    approvalGate.next(drainConnectionsTask);

    // Phase 4: Cutover
    drainConnectionsTask.next(finalLagCheckTask);
    finalLagCheckTask.next(promoteTask);
    promoteTask.next(waitAfterPromote);
    waitAfterPromote.next(resetSequencesTask);
    resetSequencesTask.next(updateEndpointTask);
    updateEndpointTask.next(createReaderTask);
    createReaderTask.next(setupDmsReverseTask);
    setupDmsReverseTask.next(warmupClusterTask);

    // Phase 5: Post-cutover monitoring (health check loop)
    warmupClusterTask.next(initHealthCounter);
    initHealthCounter.next(resolveMaxChecks);
    setMaxChecksFromInput.next(healthCheckTask);
    setMaxChecksDefault.next(healthCheckTask);
    healthCheckTask.next(recordHealth);
    resetFailures.next(evaluateHealth);
    incrementFailures.next(evaluateHealth);
    waitBetweenChecks.next(healthCheckTask);

    // Health loop complete → success
    healthLoopComplete.next(notifySuccess);

    rollbackTask.next(notifyRollback);

    // --- Error handling ---
    const handleError = new sfn.Pass(this, 'CaptureError', {
      resultPath: '$.error',
    });
    handleError.next(notifyFailure);

    validateTask.addCatch(handleError, { resultPath: '$.error' });
    migrateParamsTask.addCatch(handleError, { resultPath: '$.error' });
    createReplicaTask.addCatch(handleError, { resultPath: '$.error' });
    addInstanceTask.addCatch(handleError, { resultPath: '$.error' });
    checkLagTask.addCatch(handleError, { resultPath: '$.error' });
    preCutoverTask.addCatch(handleError, { resultPath: '$.error' });
    createReaderTask.addCatch(handleError, { resultPath: '$.error' });
    drainConnectionsTask.addCatch(handleError, { resultPath: '$.error' });
    finalLagCheckTask.addCatch(handleError, { resultPath: '$.error' });
    promoteTask.addCatch(handleError, { resultPath: '$.error' });
    resetSequencesTask.addCatch(handleError, { resultPath: '$.error' });
    updateEndpointTask.addCatch(handleError, { resultPath: '$.error' });
    setupDmsReverseTask.addCatch(handleError, { resultPath: '$.error' });
    warmupClusterTask.addCatch(handleError, { resultPath: '$.error' });
    healthCheckTask.addCatch(handleError, { resultPath: '$.error' });
    rollbackTask.addCatch(handleError, { resultPath: '$.error' });

    // --- State Machine ---
    const stateMachine = new sfn.StateMachine(this, 'MigrationStateMachine', {
      stateMachineName: 'aurora-rds-to-aurora-migration',
      definitionBody: sfn.DefinitionBody.fromChainable(validateTask),
      timeout: cdk.Duration.hours(24),
      tracingEnabled: true,
      logs: {
        destination: new logs.LogGroup(this, 'SFNLogGroup', {
          logGroupName: '/aws/stepfunctions/aurora-migration',
          retention: logs.RetentionDays.ONE_MONTH,
          removalPolicy: cdk.RemovalPolicy.RETAIN,
        }),
        level: sfn.LogLevel.ALL,
      },
    });

    // Grant state machine permission to publish to SNS (for approval gate + notifications)
    successTopic.grantPublish(stateMachine);
    failureTopic.grantPublish(stateMachine);
    approvalTopic.grantPublish(stateMachine);

    // ========================================================================
    // Outputs
    // ========================================================================
    new cdk.CfnOutput(this, 'StateMachineArn', {
      value: stateMachine.stateMachineArn,
      description: 'Start executions with: aws stepfunctions start-execution --state-machine-arn <arn> --input \'{"region":"us-east-1",...}\'',
    });

    new cdk.CfnOutput(this, 'SuccessTopicArn', { value: successTopic.topicArn });
    new cdk.CfnOutput(this, 'FailureTopicArn', { value: failureTopic.topicArn });
    new cdk.CfnOutput(this, 'ApprovalTopicArn', { value: approvalTopic.topicArn });
    new cdk.CfnOutput(this, 'VpcId', { value: vpc.vpcId });
  }
}
