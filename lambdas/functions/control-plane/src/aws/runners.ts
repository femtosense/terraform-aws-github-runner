import {
  CreateFleetCommand,
  CreateFleetResult,
  CreateTagsCommand,
  DeleteTagsCommand,
  DescribeInstancesCommand,
  DescribeInstancesResult,
  EC2Client,
  FleetLaunchTemplateOverridesRequest,
  GetSpotPlacementScoresCommand,
  Tag,
  TerminateInstancesCommand,
  _InstanceType,
} from '@aws-sdk/client-ec2';
import { GetParametersCommand, PutParameterCommand, SSMClient } from '@aws-sdk/client-ssm';
import { createChildLogger } from '@aws-github-runner/aws-powertools-util';
import { getTracedAWSV3Client, tracer } from '@aws-github-runner/aws-powertools-util';
import { getParameter } from '@aws-github-runner/aws-ssm-util';
import moment from 'moment';

import ScaleError from './../scale-runners/ScaleError';
import * as Runners from './runners.d';

const logger = createChildLogger('runners');

// femtosense: spot-placement-score-aware instance-type ordering.
// GetSpotPlacementScores has a low rate limit, so scores are cached in SSM
// Parameter Store (shared across all pool scale-up lambdas), one param per
// (region, instanceType), with a short TTL. Reorder is fail-open: any error,
// throttle, or missing score falls back to the original (priority) order, so
// the existing capacity-optimized-prioritized behavior is the safety net.
const SCORE_TTL_S = parseInt(process.env.SPOT_SCORE_CACHE_TTL || '300');
const SCORE_THRESHOLD = parseInt(process.env.SPOT_SCORE_THRESHOLD || '3');
const SCORE_PARAM_PREFIX = '/femto-gh/spot-scores';

interface CachedScore {
  score: number;
  ts: number;
}

async function readCachedScores(
  ssm: SSMClient,
  region: string,
  types: string[],
): Promise<Record<string, CachedScore>> {
  const out: Record<string, CachedScore> = {};
  const names = types.map((t) => `${SCORE_PARAM_PREFIX}/${region}/${t}`);
  for (let i = 0; i < names.length; i += 10) {
    // GetParameters accepts at most 10 names per call.
    const resp = await ssm.send(new GetParametersCommand({ Names: names.slice(i, i + 10) }));
    for (const p of resp.Parameters || []) {
      const t = (p.Name || '').split('/').pop() as string;
      try {
        out[t] = JSON.parse(p.Value || '') as CachedScore;
      } catch {
        // ignore malformed cache entry; treated as a miss
      }
    }
  }
  return out;
}

async function scoreInstanceType(
  ec2: EC2Client,
  region: string,
  instanceType: string,
  targetCapacity: number,
): Promise<number> {
  // GetSpotPlacementScores returns one score per AZ for the WHOLE type list,
  // so to get a per-type score we query a single-type list and take the best
  // AZ score (1..10).
  const resp = await ec2.send(
    new GetSpotPlacementScoresCommand({
      InstanceTypes: [instanceType],
      TargetCapacity: Math.max(targetCapacity, 1),
      SingleAvailabilityZone: true,
      RegionNames: [region],
    }),
  );
  return Math.max(0, ...(resp.SpotPlacementScores || []).map((s) => s.Score || 0));
}

// Walk a priority-ordered instance-type list and PIN the fleet to the first
// type with sufficient spot availability (best-AZ placement score >=
// threshold). capacity-optimized-prioritized only honors list order on a
// best-effort basis (it optimizes capacity first), so merely reordering does
// not reliably get the preferred type — pinning to a single type does, while
// still letting the fleet pick the best AZ for that type across all subnets.
// Returns:
//   - [winner]      when a qualifying type is found (pin to it)
//   - instanceTypes unchanged when none qualify / no scores / error
//     (fall back to the full list + capacity-optimized-prioritized)
// Single-type lists are returned unchanged (nothing to pick).
export async function pickInstanceTypesByScore(
  instanceTypes: string[],
  targetCapacity: number,
): Promise<string[]> {
  const region = process.env.AWS_REGION as string;
  if (instanceTypes.length <= 1 || !region) {
    return instanceTypes;
  }
  try {
    const ec2 = getTracedAWSV3Client(new EC2Client({ region }));
    const ssm = getTracedAWSV3Client(new SSMClient({ region }));
    const cached = await readCachedScores(ssm, region, instanceTypes);
    const nowS = Date.now() / 1000;
    const scores: Record<string, number> = {};
    const stale: string[] = [];
    for (const t of instanceTypes) {
      const c = cached[t];
      if (c && nowS - c.ts < SCORE_TTL_S) {
        scores[t] = c.score;
      } else {
        stale.push(t);
      }
    }
    if (stale.length > 0) {
      const fresh = await Promise.all(
        stale.map((t) => scoreInstanceType(ec2, region, t, targetCapacity).catch(() => -1)),
      );
      await Promise.all(
        stale.map(async (t, i) => {
          if (fresh[i] < 0) {
            return; // scoring failed for this type — leave it unscored
          }
          scores[t] = fresh[i];
          try {
            await ssm.send(
              new PutParameterCommand({
                Name: `${SCORE_PARAM_PREFIX}/${region}/${t}`,
                Type: 'String',
                Overwrite: true,
                Value: JSON.stringify({ score: fresh[i], ts: nowS } as CachedScore),
              }),
            );
          } catch {
            // cache write is best-effort; a miss just re-scores next time
          }
        }),
      );
    }
    // First type in priority order with enough availability wins (pin to it).
    for (const t of instanceTypes) {
      if ((scores[t] ?? -1) >= SCORE_THRESHOLD) {
        logger.info('Pinned fleet to highest-priority available instance type', {
          original: instanceTypes,
          pinned: t,
          scores,
        });
        return [t];
      }
    }
    // None qualify — fall back to the full priority list.
    logger.info('No instance type met the placement-score threshold; using full priority list', {
      instanceTypes,
      scores,
      threshold: SCORE_THRESHOLD,
    });
    return instanceTypes;
  } catch (e) {
    logger.warn('placement-score pick failed; using full priority list', { error: e as Error });
    return instanceTypes;
  }
}

interface Ec2Filter {
  Name: string;
  Values: string[];
}

export async function listEC2Runners(
  filters: Runners.ListRunnerFilters | undefined = undefined,
): Promise<Runners.RunnerList[]> {
  const ec2Filters = constructFilters(filters);
  const runners: Runners.RunnerList[] = [];
  for (const filter of ec2Filters) {
    runners.push(...(await getRunners(filter)));
  }
  return runners;
}

function constructFilters(filters?: Runners.ListRunnerFilters): Ec2Filter[][] {
  const ec2Statuses = filters?.statuses ? filters.statuses : ['running', 'pending'];
  const ec2Filters: Ec2Filter[][] = [];
  const ec2FiltersBase = [{ Name: 'instance-state-name', Values: ec2Statuses }];
  if (filters) {
    if (filters.environment !== undefined) {
      ec2FiltersBase.push({ Name: 'tag:ghr:environment', Values: [filters.environment] });
    }
    if (filters.runnerType && filters.runnerOwner) {
      ec2FiltersBase.push({ Name: `tag:ghr:Type`, Values: [filters.runnerType] });
      ec2FiltersBase.push({ Name: `tag:ghr:Owner`, Values: [filters.runnerOwner] });
    }
    if (filters.orphan) {
      ec2FiltersBase.push({ Name: 'tag:ghr:orphan', Values: ['true'] });
    }
  }

  for (const key of ['tag:ghr:Application']) {
    const filter = [...ec2FiltersBase];
    filter.push({ Name: key, Values: ['github-action-runner'] });
    ec2Filters.push(filter);
  }
  return ec2Filters;
}

async function getRunners(ec2Filters: Ec2Filter[]): Promise<Runners.RunnerList[]> {
  const ec2 = getTracedAWSV3Client(new EC2Client({ region: process.env.AWS_REGION }));
  const runners: Runners.RunnerList[] = [];
  let nextToken;
  let hasNext = true;
  while (hasNext) {
    const instances: DescribeInstancesResult = await ec2.send(
      new DescribeInstancesCommand({ Filters: ec2Filters, NextToken: nextToken }),
    );
    hasNext = instances.NextToken ? true : false;
    nextToken = instances.NextToken;
    runners.push(...getRunnerInfo(instances));
  }
  return runners;
}

function getRunnerInfo(runningInstances: DescribeInstancesResult) {
  const runners: Runners.RunnerList[] = [];
  if (runningInstances.Reservations) {
    for (const r of runningInstances.Reservations) {
      if (r.Instances) {
        for (const i of r.Instances) {
          runners.push({
            instanceId: i.InstanceId as string,
            launchTime: i.LaunchTime,
            owner: i.Tags?.find((e) => e.Key === 'ghr:Owner')?.Value as string,
            type: i.Tags?.find((e) => e.Key === 'ghr:Type')?.Value as string,
            repo: i.Tags?.find((e) => e.Key === 'ghr:Repo')?.Value as string,
            org: i.Tags?.find((e) => e.Key === 'ghr:Org')?.Value as string,
            orphan: i.Tags?.find((e) => e.Key === 'ghr:orphan')?.Value === 'true',
            runnerId: i.Tags?.find((e) => e.Key === 'ghr:github_runner_id')?.Value as string,
            bypassRemoval: i.Tags?.find((e) => e.Key === 'ghr:bypass-removal')?.Value === 'true',
          });
        }
      }
    }
  }
  return runners;
}

// femtosense customization: claim-tag lookup. Returns true if any
// running/pending EC2 instance is tagged with matching claim_(run_id|job_name|
// matrix_key) for the given environment. Used by reactive scale-up to skip
// launch when a prewarmed instance is already in flight for this exact job.
export async function hasMatchingClaim(
  environment: string,
  runId: string,
  jobName: string,
  matrixKey: string,
): Promise<boolean> {
  const ec2 = getTracedAWSV3Client(new EC2Client({ region: process.env.AWS_REGION }));
  try {
    const resp: DescribeInstancesResult = await ec2.send(
      new DescribeInstancesCommand({
        Filters: [
          { Name: 'tag:ghr:Application', Values: ['github-action-runner'] },
          { Name: 'tag:ghr:environment', Values: [environment] },
          { Name: 'tag:ghr:claim_run_id', Values: [runId] },
          { Name: 'tag:ghr:claim_job_name', Values: [jobName] },
          { Name: 'tag:ghr:claim_matrix_key', Values: [matrixKey || '_default'] },
          { Name: 'instance-state-name', Values: ['pending', 'running'] },
        ],
      }),
    );
    for (const r of resp.Reservations || []) {
      if ((r.Instances || []).length > 0) return true;
    }
    return false;
  } catch (e) {
    // Fail-open: any EC2 API error → assume no claim → reactive launches.
    // Worst case is an extra orphan; never starves a real queued job.
    logger.warn('claim-tag check failed; falling back to no-claim', { error: (e as Error).message });
    return false;
  }
}

export async function terminateRunner(instanceId: string): Promise<void> {
  logger.debug(`Runner '${instanceId}' will be terminated.`);
  const ec2 = getTracedAWSV3Client(new EC2Client({ region: process.env.AWS_REGION }));
  await ec2.send(new TerminateInstancesCommand({ InstanceIds: [instanceId] }));
  logger.debug(`Runner ${instanceId} has been terminated.`);
}

export async function tag(instanceId: string, tags: Tag[]): Promise<void> {
  logger.debug(`Tagging '${instanceId}'`, { tags });
  const ec2 = getTracedAWSV3Client(new EC2Client({ region: process.env.AWS_REGION }));
  await ec2.send(new CreateTagsCommand({ Resources: [instanceId], Tags: tags }));
}

export async function untag(instanceId: string, tags: Tag[]): Promise<void> {
  logger.debug(`Untagging '${instanceId}'`, { tags });
  const ec2 = getTracedAWSV3Client(new EC2Client({ region: process.env.AWS_REGION }));
  await ec2.send(new DeleteTagsCommand({ Resources: [instanceId], Tags: tags }));
}

function generateFleetOverrides(
  subnetIds: string[],
  instancesTypes: string[],
  amiId?: string,
): FleetLaunchTemplateOverridesRequest[] {
  const result: FleetLaunchTemplateOverridesRequest[] = [];
  subnetIds.forEach((s) => {
    instancesTypes.forEach((i) => {
      const item: FleetLaunchTemplateOverridesRequest = {
        SubnetId: s,
        InstanceType: i as _InstanceType,
        ImageId: amiId,
      };
      result.push(item);
    });
  });
  return result;
}

export async function createRunner(runnerParameters: Runners.RunnerInputParameters): Promise<string[]> {
  logger.debug('Runner configuration.', {
    runner: {
      configuration: {
        ...runnerParameters,
      },
    },
  });

  const ec2Client = getTracedAWSV3Client(new EC2Client({ region: process.env.AWS_REGION }));
  const amiIdOverride = await getAmiIdOverride(runnerParameters);

  const fleet: CreateFleetResult = await createInstances(runnerParameters, amiIdOverride, ec2Client);

  const instances: string[] = await processFleetResult(fleet, runnerParameters);

  logger.info(`Created instance(s): ${instances.join(',')}`);

  return instances;
}

async function processFleetResult(
  fleet: CreateFleetResult,
  runnerParameters: Runners.RunnerInputParameters,
): Promise<string[]> {
  const instances: string[] = fleet.Instances?.flatMap((i) => i.InstanceIds?.flatMap((j) => j) || []) || [];

  if (instances.length === runnerParameters.numberOfRunners) {
    return instances;
  }

  logger.warn(
    `${
      instances.length === 0 ? 'No' : instances.length + ' off ' + runnerParameters.numberOfRunners
    } instances created.`,
    { data: fleet },
  );

  const errors = fleet.Errors?.flatMap((e) => e.ErrorCode || '') || [];

  if (
    errors.some((e) => runnerParameters.onDemandFailoverOnError?.includes(e)) &&
    runnerParameters.ec2instanceCriteria.targetCapacityType === 'spot'
  ) {
    logger.warn(`Create fleet failed, initatiing fall back to on demand instances.`);
    logger.debug('Create fleet failed.', { data: fleet.Errors });
    const numberOfInstances = runnerParameters.numberOfRunners - instances.length;
    const instancesOnDemand = await createRunner({
      ...runnerParameters,
      numberOfRunners: numberOfInstances,
      onDemandFailoverOnError: ['InsufficientInstanceCapacity'],
      ec2instanceCriteria: { ...runnerParameters.ec2instanceCriteria, targetCapacityType: 'on-demand' },
    });
    instances.push(...instancesOnDemand);
    return instances;
  }

  const scaleErrors = runnerParameters.scaleErrors;

  const failedCount = countScaleErrors(errors, scaleErrors);
  if (failedCount > 0) {
    logger.warn('Create fleet failed, ScaleError will be thrown to trigger retry for ephemeral runners.');
    logger.debug('Create fleet failed.', { data: fleet.Errors });
    throw new ScaleError(failedCount);
  }

  logger.warn('Create fleet failed, error not recognized as scaling error.', { data: fleet.Errors });
  throw Error('Create fleet failed, no instance created.');
}

function countScaleErrors(errors: string[], scaleErrors: string[]): number {
  return errors.reduce((acc, e) => (scaleErrors.includes(e) ? acc + 1 : acc), 0);
}

async function getAmiIdOverride(runnerParameters: Runners.RunnerInputParameters): Promise<string | undefined> {
  if (!runnerParameters.amiIdSsmParameterName) {
    return undefined;
  }

  try {
    const amiIdOverride = await getParameter(runnerParameters.amiIdSsmParameterName);
    logger.debug(`AMI override SSM parameter (${runnerParameters.amiIdSsmParameterName}) set to: ${amiIdOverride}`);
    return amiIdOverride;
  } catch (e) {
    logger.debug(
      `Failed to lookup runner AMI ID from SSM parameter: ${runnerParameters.amiIdSsmParameterName}. ` +
        'Please ensure that the given parameter exists on this region and contains a valid runner AMI ID',
      { error: e },
    );
    throw new Error(`Failed to lookup runner AMI ID from SSM parameter: ${runnerParameters.amiIdSsmParameterName},
       ${e}`);
  }
}

async function createInstances(
  runnerParameters: Runners.RunnerInputParameters,
  amiIdOverride: string | undefined,
  ec2Client: EC2Client,
) {
  const tags = [
    { Key: 'ghr:Application', Value: 'github-action-runner' },
    { Key: 'ghr:created_by', Value: runnerParameters.source },
    { Key: 'ghr:Type', Value: runnerParameters.runnerType },
    { Key: 'ghr:Owner', Value: runnerParameters.runnerOwner },
  ];

  if (runnerParameters.tracingEnabled) {
    const traceId = tracer.getRootXrayTraceId();
    tags.push({ Key: 'ghr:trace_id', Value: traceId! });
  }

  // femtosense: claim tags piped through from scaleUp for prewarm-sourced
  // launches, so a later reactive scale-up can find this instance by tag.
  if (runnerParameters.extraTags && runnerParameters.extraTags.length > 0) {
    tags.push(...runnerParameters.extraTags);
  }

  let fleet: CreateFleetResult;
  try {
    // see for spec https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_CreateFleet.html
    const createFleetCommand = new CreateFleetCommand({
      LaunchTemplateConfigs: [
        {
          LaunchTemplateSpecification: {
            LaunchTemplateName: runnerParameters.launchTemplateName,
            Version: '$Default',
          },
          Overrides: generateFleetOverrides(
            runnerParameters.subnets,
            runnerParameters.ec2instanceCriteria.instanceTypes,
            amiIdOverride,
          ),
        },
      ],
      SpotOptions: {
        MaxTotalPrice: runnerParameters.ec2instanceCriteria.maxSpotPrice,
        AllocationStrategy: runnerParameters.ec2instanceCriteria.instanceAllocationStrategy,
      },
      TargetCapacitySpecification: {
        TotalTargetCapacity: runnerParameters.numberOfRunners,
        DefaultTargetCapacityType: runnerParameters.ec2instanceCriteria.targetCapacityType,
      },
      TagSpecifications: [
        {
          ResourceType: 'instance',
          Tags: tags,
        },
        {
          ResourceType: 'volume',
          Tags: tags,
        },
      ],
      Type: 'instant',
    });
    fleet = await ec2Client.send(createFleetCommand);
  } catch (e) {
    logger.warn('Create fleet request failed.', { error: e as Error });
    throw e;
  }
  return fleet;
}

// If launchTime is undefined, this will return false
export function bootTimeExceeded(ec2Runner: { launchTime?: Date }): boolean {
  const runnerBootTimeInMinutes = process.env.RUNNER_BOOT_TIME_IN_MINUTES;
  const launchTimePlusBootTime = moment(ec2Runner.launchTime).utc().add(runnerBootTimeInMinutes, 'minutes');
  return launchTimePlusBootTime < moment(new Date()).utc();
}
