import { CfnOutput, RemovalPolicy, Stack, StackProps, Tags } from 'aws-cdk-lib';
import * as ecr from 'aws-cdk-lib/aws-ecr';
import { Construct } from 'constructs';

/**
 * The three image registries, apart from the stack whose instances pull from
 * them: images have to be pushed after the registries exist and before the
 * instances boot, and one stack has no such moment.
 */
export class H2ProxyRegistryStack extends Stack {
  readonly proxy: ecr.Repository;
  readonly backend: ecr.Repository;
  // The generator ships as an image for the same reason the proxy does: the
  // alternative is a Rust toolchain on the box and a `cargo build` whose
  // output nobody can tie back to a commit.
  //
  // It has to ship at all because `h2load` cannot measure a tail: it is
  // closed-loop, so a stall is measured once instead of in everything that
  // queued behind it (bench/README.md).
  readonly loadGen: ecr.Repository;

  constructor(scope: Construct, id: string, props?: StackProps) {
    super(scope, id, props);

    const repository = (name: string) => {
      const repo = new ecr.Repository(this, `${name}Image`, {
        imageScanOnPush: true,
        removalPolicy: RemovalPolicy.DESTROY,
        emptyOnDelete: true,
      });
      new CfnOutput(this, `${name}RepositoryUri`, {
        value: repo.repositoryUri,
        description: 'Push the linux/arm64 image here, tagged with its git commit',
      });
      return repo;
    };
    this.proxy = repository('Proxy');
    this.backend = repository('Backend');
    this.loadGen = repository('LoadGen');

    Tags.of(this).add('project', 'h2proxy');
  }
}
