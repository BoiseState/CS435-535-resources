"""CS435/535 Chapter 10 demo: Machine Learning with MLlib (PySpark).

Runs every example from the slides end to end.

By default it builds a synthetic table shaped like the book's cleaned
San Francisco Airbnb data set (same column names and types, ~7,100 rows),
so it runs anywhere. To use the real data set from the book's repo
(databricks/LearningSparkV2, sf-airbnb-clean.parquet), pass its path:

    pip install pyspark==4.2.0 numpy pandas      (needs Java 17+)
    python ch10_mllib_demo.py                     # synthetic data
    python ch10_mllib_demo.py /path/to/sf-airbnb-clean.parquet
"""
import sys
import time

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, exp, lit, log

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import (OneHotEncoder, RFormula, StringIndexer,
                                VectorAssembler)
from pyspark.ml.regression import (DecisionTreeRegressor, LinearRegression,
                                   RandomForestRegressor)
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   ClusteringEvaluator, RegressionEvaluator)
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

spark = (SparkSession.builder.appName("ch10-mllib").master("local[*]")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def banner(msg):
    print("\n" + "=" * 72 + "\n" + msg + "\n" + "=" * 72)


# --- Synthetic stand-in for sf-airbnb-clean.parquet -------------------------
def make_airbnb(n=7146, seed=7):
    rng = np.random.default_rng(seed)
    hoods = ["Western Addition", "Bernal Heights", "Haight Ashbury", "Mission",
             "South of Market", "Downtown/Civic Center", "Noe Valley",
             "Castro/Upper Market", "Outer Sunset", "Inner Richmond",
             "Nob Hill", "Marina", "Potrero Hill", "Russian Hill",
             "Pacific Heights", "North Beach", "Bayview", "Excelsior",
             "Financial District", "Outer Richmond", "Inner Sunset",
             "Chinatown", "Glen Park", "Twin Peaks", "West of Twin Peaks",
             "Visitacion Valley", "Ocean View", "Outer Mission",
             "Parkside", "Lakeshore", "Seacliff", "Crocker Amazon",
             "Diamond Heights", "Presidio Heights", "Presidio",
             "Golden Gate Park"]                     # 36 values (> maxBins=32)
    hood_premium = dict(zip(hoods, rng.normal(0, 0.25, len(hoods))))
    room = rng.choice(["Entire home/apt", "Private room", "Shared room"],
                      n, p=[0.62, 0.34, 0.04])
    prop = rng.choice(["Apartment", "House", "Condominium", "Guest suite",
                       "Townhouse", "Loft", "Boutique hotel", "Other"],
                      n, p=[.45, .22, .1, .08, .05, .04, .03, .03])
    hood = rng.choice(hoods, n)
    bedrooms = np.clip(rng.poisson(1.0, n) + 1, 1, 6).astype(float)
    bedrooms[room != "Entire home/apt"] = 1.0
    accommodates = np.clip(bedrooms * 2 + rng.integers(-1, 2, n), 1, 16)
    bathrooms = np.clip(np.round(bedrooms / 2 + rng.choice([0, .5, 1], n) * 2) / 2,
                        1, 5)
    beds = np.clip(bedrooms + rng.integers(0, 2, n), 1, 10)
    reviews = rng.negative_binomial(1, 0.02, n).astype(float)
    min_nights = rng.choice([1, 2, 3, 4, 7, 30], n,
                            p=[.3, .3, .2, .05, .05, .1]).astype(float)
    rating = np.clip(rng.normal(95, 5, n), 20, 100).round()
    rating_na = (rng.random(n) < 0.18).astype(float)
    rating[rating_na == 1] = 97.0                  # median-imputed
    superhost = rng.choice(["t", "f"], n, p=[.35, .65])
    instant = rng.choice(["t", "f"], n, p=[.4, .6])
    cancel = rng.choice(["flexible", "moderate", "strict_14_with_grace_period",
                         "super_strict_30"], n, p=[.25, .3, .42, .03])
    lat = 37.76 + rng.normal(0, 0.02, n)
    lon = -122.43 + rng.normal(0, 0.025, n)

    logp = (4.1 + 0.33 * bedrooms + 0.05 * accommodates
            + np.where(room == "Entire home/apt", 0.45,
                       np.where(room == "Private room", 0.0, -0.4))
            + np.vectorize(hood_premium.get)(hood)
            + np.where(instant == "t", -0.08, 0.05)
            + np.where(cancel == "strict_14_with_grace_period", 0.12, 0.0)
            + np.where(prop == "Boutique hotel", 0.3, 0.0)
            - 0.002 * reviews - 0.01 * min_nights
            + rng.normal(0, 0.55, n))
    price = np.clip(np.round(np.exp(logp)), 10, 10000).astype(float)

    pdf = pd.DataFrame({
        "host_is_superhost": superhost, "cancellation_policy": cancel,
        "instant_bookable": instant, "neighbourhood_cleansed": hood,
        "property_type": prop, "room_type": room,
        "latitude": lat, "longitude": lon,
        "accommodates": accommodates.astype(float), "bathrooms": bathrooms,
        "bedrooms": bedrooms, "beds": beds.astype(float),
        "minimum_nights": min_nights, "number_of_reviews": reviews,
        "review_scores_rating": rating, "review_scores_rating_na": rating_na,
        "price": price})
    return spark.createDataFrame(pdf)


if len(sys.argv) > 1:
    airbnbDF = spark.read.parquet(sys.argv[1])
else:
    airbnbDF = make_airbnb()

banner("Data ingestion and exploration")
airbnbDF.select("neighbourhood_cleansed", "room_type", "bedrooms", "bathrooms",
                "number_of_reviews", "price").show(5)

# --- Train/test split --------------------------------------------------------
banner("Train/test split")
trainDF, testDF = airbnbDF.randomSplit([.8, .2], seed=42)
trainDF.cache()
print(f"There are {trainDF.count()} rows in the training set, "
      f"and {testDF.count()} in the test set")

# --- Transformer: VectorAssembler -------------------------------------------
banner("VectorAssembler (a transformer)")
vecAssembler = VectorAssembler(inputCols=["bedrooms"], outputCol="features")
vecTrainDF = vecAssembler.transform(trainDF)
vecTrainDF.select("bedrooms", "features", "price").show(5)

# --- Estimator: LinearRegression --------------------------------------------
banner("LinearRegression (an estimator)")
lr = LinearRegression(featuresCol="features", labelCol="price")
lrModel = lr.fit(vecTrainDF)
m = round(lrModel.coefficients[0], 2)
b = round(lrModel.intercept, 2)
print(f"The formula for the linear regression line is price = {m}*bedrooms {b:+}")

# --- Pipeline ---------------------------------------------------------------
banner("Pipeline with two stages")
pipeline = Pipeline(stages=[vecAssembler, lr])
pipelineModel = pipeline.fit(trainDF)
predDF = pipelineModel.transform(testDF)
predDF.select("bedrooms", "features", "price", "prediction").show(5)

# --- One-hot encoding --------------------------------------------------------
banner("StringIndexer + OneHotEncoder + all features")
categoricalCols = [field for (field, dataType) in trainDF.dtypes
                   if dataType == "string"]
indexOutputCols = [x + "Index" for x in categoricalCols]
oheOutputCols = [x + "OHE" for x in categoricalCols]
stringIndexer = StringIndexer(inputCols=categoricalCols,
                              outputCols=indexOutputCols,
                              handleInvalid="skip")
oheEncoder = OneHotEncoder(inputCols=indexOutputCols,
                           outputCols=oheOutputCols)
numericCols = [field for (field, dataType) in trainDF.dtypes
               if ((dataType == "double") & (field != "price"))]
assemblerInputs = oheOutputCols + numericCols
vecAssembler = VectorAssembler(inputCols=assemblerInputs,
                               outputCol="features")

lr = LinearRegression(labelCol="price", featuresCol="features")
pipeline = Pipeline(stages=[stringIndexer, oheEncoder, vecAssembler, lr])
pipelineModel = pipeline.fit(trainDF)
predDF = pipelineModel.transform(testDF)
predDF.select("features", "price", "prediction").show(3, truncate=60)

# RFormula does the same feature prep in one stage
rFormula = RFormula(formula="price ~ .", featuresCol="features",
                    labelCol="price", handleInvalid="skip")
rfPipelineModel = Pipeline(stages=[rFormula, lr]).fit(trainDF)
print("RFormula feature vector size:",
      rfPipelineModel.transform(testDF).first()["features"].size,
      "| manual pipeline size:", predDF.first()["features"].size)

# --- Evaluation --------------------------------------------------------------
banner("Evaluating the model: RMSE, R2, baseline")
regressionEvaluator = RegressionEvaluator(predictionCol="prediction",
                                          labelCol="price", metricName="rmse")
rmse = regressionEvaluator.evaluate(predDF)
print(f"RMSE is {rmse:.1f}")
r2 = regressionEvaluator.setMetricName("r2").evaluate(predDF)
print(f"R2 is {r2:.4f}")

avgPrice = trainDF.select(avg("price")).first()[0]
baseDF = testDF.withColumn("prediction", lit(avgPrice))
regressionEvaluator.setMetricName("rmse")
print(f"Baseline (predict mean = {avgPrice:.1f}) RMSE is "
      f"{regressionEvaluator.evaluate(baseDF):.1f}")

# Log-price exercise: train on log(price), exponentiate predictions
logTrainDF = trainDF.withColumn("log_price", log(col("price")))
logLR = LinearRegression(labelCol="log_price", featuresCol="features",
                         predictionCol="log_pred")
logModel = Pipeline(stages=[stringIndexer, oheEncoder, vecAssembler,
                            logLR]).fit(logTrainDF)
expDF = (logModel.transform(testDF)
         .withColumn("prediction", exp(col("log_pred"))))
print(f"Log-price model: RMSE is {regressionEvaluator.evaluate(expDF):.1f}, "
      f"R2 is {regressionEvaluator.setMetricName('r2').evaluate(expDF):.4f}")
regressionEvaluator.setMetricName("rmse")

# --- Save and load -----------------------------------------------------------
banner("Saving and loading a PipelineModel")
pipelinePath = "/tmp/lr-pipeline-model"
pipelineModel.write().overwrite().save(pipelinePath)
savedPipelineModel = PipelineModel.load(pipelinePath)
print("Loaded stages:", [type(s).__name__ for s in savedPipelineModel.stages])

# --- Decision tree -----------------------------------------------------------
banner("Decision tree: the maxBins error, then the fix")
dt = DecisionTreeRegressor(labelCol="price")
assemblerInputs = indexOutputCols + numericCols
vecAssembler = VectorAssembler(inputCols=assemblerInputs, outputCol="features")
stages = [stringIndexer, vecAssembler, dt]
pipeline = Pipeline(stages=stages)
try:
    pipelineModel = pipeline.fit(trainDF)       # This line should error
except Exception as e:
    msg = str(e)
    i = msg.find("requirement failed")
    print("Failed as expected:\n ", msg[i:i + 300] if i >= 0 else msg[:300])

dt.setMaxBins(40)
pipelineModel = pipeline.fit(trainDF)
dtModel = pipelineModel.stages[-1]
print("\n".join(dtModel.toDebugString.splitlines()[:8]), "\n  ...")

featureImp = pd.DataFrame(
    list(zip(vecAssembler.getInputCols(), dtModel.featureImportances)),
    columns=["feature", "importance"])
print(featureImp.sort_values(by="importance", ascending=False).head(8)
      .to_string(index=False))
dtPred = pipelineModel.transform(testDF)
print(f"Decision tree: RMSE {regressionEvaluator.evaluate(dtPred):.1f}, "
      f"R2 {regressionEvaluator.setMetricName('r2').evaluate(dtPred):.4f}")
regressionEvaluator.setMetricName("rmse")

# --- Random forest + cross-validation ---------------------------------------
banner("Random forest with 3-fold cross-validation")
rf = RandomForestRegressor(labelCol="price", maxBins=40, seed=42)
pipeline = Pipeline(stages=[stringIndexer, vecAssembler, rf])
paramGrid = (ParamGridBuilder()
             .addGrid(rf.maxDepth, [2, 4, 6])
             .addGrid(rf.numTrees, [10, 100])
             .build())
evaluator = RegressionEvaluator(labelCol="price", predictionCol="prediction",
                                metricName="rmse")
cv = CrossValidator(estimator=pipeline, evaluator=evaluator,
                    estimatorParamMaps=paramGrid, numFolds=3, seed=42)

t0 = time.time()
cvModel = cv.fit(trainDF)
t_seq = time.time() - t0
print(f"pipeline inside CV, parallelism=1: {t_seq:.1f} s")
for params, metric in zip(cvModel.getEstimatorParamMaps(), cvModel.avgMetrics):
    print({p.name: v for p, v in params.items()}, f"avg RMSE = {metric:.1f}")

t0 = time.time()
cvModel = cv.setParallelism(4).fit(trainDF)
print(f"pipeline inside CV, parallelism=4: {time.time() - t0:.1f} s")

cv = CrossValidator(estimator=rf, evaluator=evaluator,
                    estimatorParamMaps=paramGrid, numFolds=3,
                    parallelism=4, seed=42)
pipeline = Pipeline(stages=[stringIndexer, vecAssembler, cv])
t0 = time.time()
pipelineModel = pipeline.fit(trainDF)
print(f"CV inside pipeline,  parallelism=4: {time.time() - t0:.1f} s")

best = pipelineModel.stages[-1].bestModel
print(f"Best model: maxDepth={best.getMaxDepth()}, numTrees={best.getNumTrees}")
rfPred = pipelineModel.transform(testDF)
print(f"Tuned random forest on test set: RMSE "
      f"{evaluator.evaluate(rfPred):.1f}, R2 "
      f"{evaluator.setMetricName('r2').evaluate(rfPred):.4f}")

# --- Beyond the chapter: classification and clustering ----------------------
banner("Classification: is a listing expensive (price > 200)?")
clsTrainDF = trainDF.withColumn("label", (col("price") > 200).cast("double"))
clsTestDF = testDF.withColumn("label", (col("price") > 200).cast("double"))
clsVecAssembler = VectorAssembler(
    inputCols=oheOutputCols + numericCols,
    outputCol="features")
logReg = LogisticRegression(labelCol="label", featuresCol="features")
clsModel = Pipeline(stages=[stringIndexer, oheEncoder, clsVecAssembler,
                            logReg]).fit(clsTrainDF)
clsPred = clsModel.transform(clsTestDF)
clsPred.select("price", "label", "probability", "prediction").show(3, truncate=False)
auc = BinaryClassificationEvaluator(labelCol="label").evaluate(clsPred)
acc = clsPred.where(col("label") == col("prediction")).count() / clsPred.count()
base = clsTestDF.where(col("label") == 0).count() / clsTestDF.count()
print(f"AUC = {auc:.3f}, accuracy = {acc:.3f}, "
      f"baseline accuracy (always 'not expensive') = {base:.3f}")

banner("Clustering: k-means on location")
locDF = VectorAssembler(inputCols=["latitude", "longitude"],
                        outputCol="features").transform(airbnbDF)
for k in [2, 4, 6]:
    kmModel = KMeans(k=k, seed=42).fit(locDF)
    sil = ClusteringEvaluator().evaluate(kmModel.transform(locDF))
    print(f"k={k}: silhouette = {sil:.3f}")
kmModel = KMeans(k=4, seed=42).fit(locDF)
print("Cluster centers (lat, lon):", [c.round(3).tolist()
                                      for c in kmModel.clusterCenters()])

spark.stop()
