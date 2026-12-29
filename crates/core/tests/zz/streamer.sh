# Hudi Streamer with an Avro schema whose n and s have non-null defaults: insert, then an upsert that carries the defaults.
set -e; O=$1; W=$RUNNER_TEMP/st; mkdir -p $W
cat > $W/s.avsc <<'X'
{"type":"record","name":"t","namespace":"n","fields":[{"name":"id","type":"string"},{"name":"ts","type":"long"},{"name":"n","type":"int","default":0},{"name":"s","type":"string","default":""},{"name":"Op","type":"string","default":"I"}]}
X
SUB=$(ls -d $RUNNER_TEMP/sp/lib/python*/site-packages/pyspark)/bin/spark-submit
for v in 6 8 9; do
  S=$W/src$v; mkdir -p $S; T=$O/v$v/nondef/schema_default
  for i in 1 2; do
    [ $i = 1 ] && echo '{"id":"a","ts":1,"n":1,"s":"x","Op":"I"}' > $S/1.json || { sleep 2; echo '{"id":"a","ts":2,"n":0,"s":"","Op":"U"}' > $S/2.json; }
    $SUB --master 'local[2]' --driver-memory 3g --conf spark.serializer=org.apache.spark.serializer.KryoSerializer --conf spark.ui.enabled=false \
      --jars $RUNNER_TEMP/rel.jar --class org.apache.hudi.utilities.streamer.HoodieStreamer $RUNNER_TEMP/util.jar \
      --table-type MERGE_ON_READ --op UPSERT --target-base-path $T --target-table t --source-ordering-field ts --disable-compaction \
      --source-class org.apache.hudi.utilities.sources.JsonDFSSource --schemaprovider-class org.apache.hudi.utilities.schema.FilebasedSchemaProvider \
      --payload-class org.apache.hudi.common.model.OverwriteNonDefaultsWithLatestAvroPayload \
      --hoodie-conf hoodie.streamer.source.dfs.root=$S --hoodie-conf hoodie.streamer.schemaprovider.source.schema.file=$W/s.avsc \
      --hoodie-conf hoodie.datasource.write.recordkey.field=id --hoodie-conf hoodie.datasource.write.partitionpath.field= \
      --hoodie-conf hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.NonpartitionedKeyGenerator \
      --hoodie-conf hoodie.write.table.version=$v --hoodie-conf hoodie.write.auto.upgrade=false > $W/log$v$i 2>&1 || { echo "P3 STREAMER FAILED v$v round $i"; grep -E "Exception|Caused" $W/log$v$i | head -6 | cut -c1-300; }
  done
  grep -hE "payload|merge.mode|partial.update|table.version|create.schema" $T/.hoodie/hoodie.properties | sed "s/^/P3 props v$v schema_default: /" | cut -c1-600 || true
done
