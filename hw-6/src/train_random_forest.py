"""RandomForestClassifier: подбор по заранее заданной сетке на проверочной части."""
import csv, itertools, json, time, urllib.request
from   pyspark.ml.feature        import VectorAssembler
from   pyspark.ml.classification import RandomForestClassifier
from   pyspark.ml.functions      import vector_to_array
from   evaluate                  import RESULTS, load_config, get_spark, load_parts, resources, \
                                        log_time, save_predictions, update_json, metrics


def to_pred(model, df):
    return model.transform(df).select("id", "label", vector_to_array("probability")[1].alias("p1"))


def dump_stages(spark, job_group):
    """Стадии одного запуска из REST API интерфейса Spark (то же, что вкладка Stages)."""
    sc  = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    stages = json.loads(urllib.request.urlopen(url).read())
    jobs = set(sc.statusTracker().getJobIdsForGroup(job_group))
    stage_ids = {s for j in jobs for s in sc.statusTracker().getJobInfo(j).stageIds}
    rows = [{"stage_id": s["stageId"], "name": s["name"][:60], "tasks": s["numTasks"],
             "executor_run_ms": s["executorRunTime"], "input_bytes": s["inputBytes"],
             "shuffle_read_bytes": s["shuffleReadBytes"], "shuffle_write_bytes": s["shuffleWriteBytes"],
             "spill_bytes": s["memoryBytesSpilled"] + s["diskBytesSpilled"]}
            for s in stages if s["stageId"] in stage_ids]
    rows.sort(key=lambda r: r["stage_id"])
    with (RESULTS / "rf_spark_stages.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)


def main():
    cfg, g = load_config(), load_config()["rf"]
    spark  = get_spark(cfg, "hw06-rf")
    parts  = load_parts(spark, cfg)
    res    = resources(spark, cfg)
    asm    = VectorAssembler(inputCols=cfg["features"], outputCol="features")
    train, valid, test = (asm.transform(parts[k]).cache() for k in ("train", "valid", "test"))
    for df in (train, valid, test): df.count()
    grid = list(itertools.product(g["numTrees"], g["maxDepth"], g["maxBins"], g["featureSubsetStrategy"]))
    runs, t_tune = [], time.perf_counter()
    for nt, md, mb, fs in grid:
        if time.perf_counter() - t_tune > g["budget_seconds"]:
            print("Бюджет исчерпан, оставшиеся конфигурации пропущены"); break
        rf = RandomForestClassifier(numTrees=nt, maxDepth=md, maxBins=mb, featureSubsetStrategy=fs,
                                    subsamplingRate=g["subsamplingRate"], seed=cfg["seed"])
        t0 = time.perf_counter(); m = rf.fit(train); fit_s = time.perf_counter() - t0
        vm = metrics(to_pred(m, valid), cfg["threshold"])          # только проверочная часть
        runs.append({"numTrees": nt, "maxDepth": md, "maxBins": mb, "featureSubsetStrategy": fs,
                     "subsamplingRate": g["subsamplingRate"], "fit_seconds": round(fit_s, 2),
                     **{f"valid_{k}": round(v, 5) for k, v in vm.items() if k != "threshold"}})
        print(runs[-1])
    log_time("random_forest", "tuning", 1, time.perf_counter() - t_tune, res)
    with (RESULTS / "rf_grid.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=runs[0].keys()); w.writeheader(); w.writerows(runs)
    best = max(runs, key=lambda r: (r["valid_pr_auc"], -r["fit_seconds"]))
    rf = RandomForestClassifier(numTrees=best["numTrees"], maxDepth=best["maxDepth"],
                                maxBins=best["maxBins"], featureSubsetStrategy=best["featureSubsetStrategy"],
                                subsamplingRate=g["subsamplingRate"], seed=cfg["seed"])
    for rep in range(1, cfg["repeats"] + 1):
        spark.sparkContext.setJobGroup(f"rf_fit_{rep}", "final rf fit")
        t0 = time.perf_counter(); model = rf.fit(train)
        log_time("random_forest", "fit", rep, time.perf_counter() - t0, res)
        spark.sparkContext.setJobGroup(f"rf_pred_{rep}", "final rf predict")
        t0 = time.perf_counter(); pred = to_pred(model, test).cache(); pred.count()
        log_time("random_forest", "predict", rep, time.perf_counter() - t0, res)
    dump_stages(spark, "rf_fit_1")
    save_predictions(pred, "random_forest")
    imp = dict(zip(cfg["features"], map(float, model.featureImportances.toArray())))
    update_json(RESULTS / "model_params.json", "random_forest", {
        **{k: best[k] for k in ("numTrees", "maxDepth", "maxBins", "featureSubsetStrategy", "subsamplingRate")},
        "seed": cfg["seed"], "trees_built": model.getNumTrees,
        "max_tree_depth": max(t.depth for t in model.trees),
        "total_nodes": model.totalNumNodes, "feature_importances": imp})
    print(best, imp)


if __name__ == "__main__":
    main()
