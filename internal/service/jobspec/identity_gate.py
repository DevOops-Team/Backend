"""Read-only first init container: ckpt-init cannot run before its identity is bound."""
import os
import time


def ready(item, job_id, generation, token):
    if int(item.get('generation', 0)) != generation:
        return False
    name = f'job-{job_id}-g{generation:04d}'
    # Relocator owns these fields; Backend neither writes nor removes them.
    if item.get('new_jobset_name') == name and item.get('new_jobset_uid'):
        return True
    return bool(item.get('jobset_name') == name and item.get('jobset_uid')
                and token and item.get('jobset_identity_token') == token)


def wait(table, job_id, generation, token, *, timeout=120, clock=time.monotonic, sleep=time.sleep):
    deadline = clock() + timeout
    while clock() < deadline:
        item = table.get_item(Key={'job_id': job_id}, ConsistentRead=True).get('Item', {})
        actual = int(item.get('generation', 0))
        if actual > generation:
            raise SystemExit('jobset identity gate: generation moved; refusing ckpt-init')
        if ready(item, job_id, generation, token):
            return
        sleep(1)
    raise SystemExit('jobset identity gate: identity not recorded within 120s; refusing ckpt-init')


def main():
    import boto3
    from botocore.config import Config
    # API errors fail closed. SDK retries are bounded; this gate never writes to the table.
    table = boto3.resource('dynamodb', region_name=os.environ['AWS_REGION'],
                           config=Config(connect_timeout=3, read_timeout=5,
                                         retries={'mode': 'standard', 'total_max_attempts': 3})).Table(os.environ['FENCING_TABLE'])
    wait(table, os.environ['JOB_ID'], int(os.environ['GENERATION']), os.environ['JOBSET_IDENTITY_TOKEN'])


if __name__ == '__main__':
    main()
