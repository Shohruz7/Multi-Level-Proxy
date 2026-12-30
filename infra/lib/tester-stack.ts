import { CfnOutput, Stack, StackProps, Tags } from 'aws-cdk-lib';
import * as iam from 'aws-cdk-lib/aws-iam';
import { Construct } from 'constructs';

export interface H2ProxyTesterStackProps extends StackProps {
  /** The stack this role may look up: the one the bench scripts measure. */
  benchStackName: string;
}

/**
 * The identity `bench/ec2.py` and `bench/compare.py` run as.
 *
 * It exists because AWS refuses SSM commands sent with `aws login` credentials
 * (docs/adr/0022, 2026-12-29) and accepts the same command from a role assumed
 * with them. Apart from the other stacks because it is free and permanent, and
 * they are neither.
 */
export class H2ProxyTesterStack extends Stack {
  constructor(scope: Construct, id: string, props: H2ProxyTesterStackProps) {
    super(scope, id, props);

    const role = new iam.Role(this, 'Tester', {
      // A fixed name, because a profile in ~/.aws/config has to spell it.
      roleName: 'h2proxy-tester',
      description: 'Runs the h2proxy benchmarks: SSM commands on h2proxy hosts only',
      assumedBy: new iam.AccountRootPrincipal(),
    });
    role.addToPolicy(new iam.PolicyStatement({
      actions: ['ssm:SendCommand'],
      resources: [`arn:${this.partition}:ssm:*::document/AWS-RunShellScript`],
    }));
    // A shell command on a host is root on it, so only on this project's hosts.
    role.addToPolicy(new iam.PolicyStatement({
      actions: ['ssm:SendCommand'],
      resources: [`arn:${this.partition}:ec2:*:${this.account}:instance/*`],
      conditions: { StringEquals: { 'ssm:resourceTag/project': 'h2proxy' } },
    }));
    role.addToPolicy(new iam.PolicyStatement({
      actions: ['cloudformation:DescribeStacks'],
      resources: [
        `arn:${this.partition}:cloudformation:*:${this.account}:stack/${props.benchStackName}/*`,
      ],
    }));
    // Neither of these can be limited to a resource.
    role.addToPolicy(new iam.PolicyStatement({
      actions: ['ssm:GetCommandInvocation', 'ec2:DescribeInstances'],
      resources: ['*'],
    }));

    Tags.of(this).add('project', 'h2proxy');
    new CfnOutput(this, 'TesterRoleArn', {
      value: role.roleArn,
      description: 'role_arn for the h2proxy-tester profile (infra/README.md)',
    });
  }
}
