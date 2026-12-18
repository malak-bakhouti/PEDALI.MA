# Demonstration de soutenance, sans toucher aux donnees des rapports :
# le streaming utilise un topic neuf et s3a://lake/demo/<horodatage>/, les graphes ecrivent dans s3a://lake/demo/gold/.
# Prerequis : cluster demarre (voir README).
#   pwsh -File scripts\demo_soutenance.ps1 streaming
#   pwsh -File scripts\demo_soutenance.ps1 graphes
param([Parameter(Mandatory)][ValidateSet("streaming", "graphes")][string]$Partie)

$ErrorActionPreference = "Stop"
$racine = Split-Path $PSScriptRoot
function Assert-Ok { if ($LASTEXITCODE -ne 0) { throw "Echec de la derniere commande (code $LASTEXITCODE)" } }
function Invoke-Jupyter([string]$script) {
    docker exec -w /home/jovyan/work pedali-jupyter bash -c ($script -replace "`r", "")
    Assert-Ok
}

if ($Partie -eq "streaming") {
    $run = Get-Date -Format "yyyyMMdd_HHmmss"
    $topic = "demo_trips_$run"
    docker exec pedali-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $topic --partitions 3 --replication-factor 1
    Assert-Ok
    # Le producteur envoie 150 evenements/s en arriere-plan pendant que Spark lit le topic.
    docker exec -d -w /home/jovyan/work pedali-jupyter python producer/producer.py --mode kafka --bootstrap kafka:9092 --topic $topic --n 50000 --limit 9000 --rate 150
    Assert-Ok
    Invoke-Jupyter "KAFKA_TOPIC=$topic BRONZE_RAW=s3a://lake/demo/$run/bronze CHECKPOINT_ROOT=s3a://lake/demo/$run/checkpoints python pipeline/part4_streaming.py --seconds 60"
}
else {
    docker cp "$racine\graphx\GraphAnalysis.scala" pedali-jupyter:/tmp/GraphAnalysis.scala
    Assert-Ok
    Invoke-Jupyter @'
set -e
for f in graph_analysis plot_network; do
  sed -e 's#{LAKE}/gold/#{LAKE}/demo/gold/#g' -e 's#"/home/jovyan/work/reports/graph_exports"#"/tmp/demo_graphes"#' graphframes/$f.py > /tmp/demo_$f.py
done
echo "=== 1/3 GraphFrames ==="
python /tmp/demo_graph_analysis.py
echo "=== 2/3 GraphX (Scala) ==="
cp /tmp/GraphAnalysis.scala /tmp/demo_graphx.scala
echo 'GraphAnalysis.main(Array("s3a://lake/demo")); sys.exit(0)' >> /tmp/demo_graphx.scala
/usr/local/spark/bin/spark-shell --master "$SPARK_MASTER" \
  --conf spark.driver.host=pedali-jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=1g --conf spark.cores.max=4 --conf spark.sql.shuffle.partitions=8 \
  --conf spark.hadoop.fs.s3a.endpoint="$S3_ENDPOINT" --conf spark.hadoop.fs.s3a.access.key="$S3_ACCESS_KEY" \
  --conf spark.hadoop.fs.s3a.secret.key="$S3_SECRET_KEY" --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  -i /tmp/demo_graphx.scala < /dev/null
echo "=== 3/3 Cartes du reseau ==="
python /tmp/demo_plot_network.py Marrakech Casablanca
'@
    $sortie = Join-Path ([IO.Path]::GetTempPath()) "pedali_demo"
    New-Item -ItemType Directory -Force $sortie | Out-Null
    docker cp pedali-jupyter:/tmp/demo_graphes/. $sortie
    Assert-Ok
    Write-Host "Cartes : $sortie"
}
