# Data Set Migration Utility for Google Big Query

# bq_dataset_migrator.py
# Change History
# Krishna & Shahed  09-Apr-2018 Gave Life
# Further enhancements planned
# Create target data set if does not exist
# Add feature to copy a single table from source to target
# Integrate this command line script to run within Airflow using Airflow variables
 

import sys
import datetime
from google.cloud import bigquery

client = bigquery.Client()


l_lock_project = 'lcg-bi-dev'
#l_lock_project = 'bi-poc-174212'

l_source_project = sys.argv[1]
l_source_dataset = sys.argv[2]

#l_source_project = 'lcg-bi-dev'
#l_source_dataset = 'mig1'

l_target_project = sys.argv[3]
l_target_dataset = sys.argv[4]

#l_target_project = 'bi-poc-174212'
#l_target_dataset = 'mig1'

now = datetime.datetime.now()
now = now.isoformat()

print('Processing Started at '+ now)

#Ensure you never overwrite Production Data
if l_target_project == l_lock_project:
  sys.exit("Target project cannot be " + l_lock_project)

source_dataset = client.dataset(l_source_dataset, project=l_source_project)
target_dataset = client.dataset(l_target_dataset, project=l_target_project)

print('Source Details:' + l_source_project + ':' + l_source_dataset)
print('Target Details:' + l_target_project + ':' + l_target_dataset)

for table in client.list_tables(source_dataset):

  source_table_ref = source_dataset.table(table.table_id)
  target_table_ref = target_dataset.table(table.table_id)

  print('Processing Table: ' + table.table_id)
  try: 
    print('Deleting Target Table')  
    client.delete_table(target_table_ref)  
  except:
    print('Target Table does not exist')
  
  print('Initiating Copy')  
  job = client.copy_table(source_table_ref, target_table_ref)  # API request
  job.result()  # Waits for job to complete.

  assert job.state == 'DONE'
  dest_table = client.get_table(target_table_ref)  # API request
  assert dest_table.num_rows > 0
  print('Copy Complete for the Table')

now = datetime.datetime.now()
now = now.isoformat()
print('Processing Completed at '+ now)

