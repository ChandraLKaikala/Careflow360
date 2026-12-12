"""Run the published monitoring SELECT statements against an isolated Spark session."""
import runpy
from pathlib import Path
from pyspark.sql import SparkSession
report = runpy.run_path(str(Path(__file__).resolve().parents[1] / "test_monitoring_observation_contract.py"))["report_query"]
spark=SparkSession.builder.master("local[2]").appName("CareFlow monitoring acceptance").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate();spark.sparkContext.setLogLevel("ERROR")
try:
 spark.sql("""CREATE TEMP VIEW stored_predictions AS SELECT p AS patient_id,1 AS encounter_id,c AS predicted_triage_acuity,'19' AS model_version,r AS model_run_id,
 current_timestamp() + make_interval(0,0,0,d) AS feature_snapshot_ts, double(age) age,
 'walk' arrival_mode,'F' sex,0.8 raw_max_probability
 FROM VALUES (1,2,'a',0,20),(1,2,'a',0,20),(2,2,'b',0,50),(3,3,'a',2,99),(4,2,'a',-15,40),(5,2,'a',-29,99) AS rows(p,c,r,d,age)""")
 spark.sql("CREATE TEMP VIEW stored_labels AS SELECT p patient_id,1 encounter_id,c triage_acuity FROM VALUES (1,2),(1,2),(2,3),(3,2),(3,4) AS rows(p,c)")
 for view in ("triage_feature_monitor","triage_model_quality","triage_version_agreement","triage_output_distribution"):
  q=report("04_train_triage_model.py",view).replace('workspace.gold.triage_model_quality','quality')
  if view=="triage_model_quality":payload="WITH "+q.split("AS WITH ",1)[1]
  else:payload=q.split(" AS\n",1)[1]
  r=spark.sql(payload)
  if view=="triage_feature_monitor":
   a=r.where("feature='age'").first();assert (a.recent_n,a.reference_n,a.recent_mean,a.comparison_scope)==(3,1,30.0,'ALL_INTAKE')
  elif view=="triage_model_quality":
   assert r.count()==2;r.createOrReplaceTempView('quality')
  elif view=="triage_version_agreement":
   assert sorted((x.model_run_id,x.scored_encounters,x.agreement_pct) for x in r.collect())==[('a',1,100.),('b',1,0.)]
  else:assert set(x.model_run_id for x in r.collect())=={'a','b'}
 print('Four exact Spark view queries passed: future/expired exclusion, missing/duplicate/conflicting labels, and separate model-run agreement.')
finally:spark.stop()
