
import sys
sys.path.insert(0, '.')

print('Testing imports...')
try:
    from job_hive import Pipeline
    print('✓ Pipeline imported successfully!')
except Exception as e:
    print(f'✗ Error importing Pipeline: {e}')
    import traceback
    traceback.print_exc()

try:
    from job_hive import Job
    print('✓ Job imported successfully!')
except Exception as e:
    print(f'✗ Error importing Job: {e}')

try:
    from job_hive import Group
    print('✓ Group imported successfully!')
except Exception as e:
    print(f'✗ Error importing Group: {e}')

print('\nAll tests completed!')
