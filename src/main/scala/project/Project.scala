package project

import org.apache.spark.SparkConf
import org.apache.spark.sql.{SaveMode, SparkSession}
import project.Parser311.parse311
import utils.Commons

object Project {

  var inputFile = ""
  var outputDir = "/output/Opt" // The output directory should NOT exist

  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf()
      .setAppName("MyProject")

    val spark = SparkSession.builder.config(sparkConf).getOrCreate()

    try {
      val sqlContext = spark.sqlContext // needed to save as CSV
      import sqlContext.implicits._

      if (args.length < 2) {
        println("The first parameter should indicate the deployment mode (\"local\" or \"remote\")")
        println("The second one if you want the optmised versin or not.")
        return
      }
      val deploymentMode = args(0)
      deploymentMode match {
        case "remote" =>
          inputFile = "/datasets/crimes.csv"
        case "local" =>
          inputFile = "/datasets/311_Service_Requests_from_2020_to_Present-sample.csv"
          sparkConf.setMaster("local[4]")
      }
      val isOptimised = args(1)
      val writeMode = deploymentMode

      val rddCalls = spark.sparkContext.textFile(Commons.getDatasetPath(deploymentMode, inputFile))

      val header = rddCalls.first() // Get header
      isOptimised match {
        case "n" =>
          println("❌ NO OPT")
          outputDir = "/output/NoOpt"

          val cleanRddCalls = rddCalls
            .filter(row => row != header) // Remove header
            .flatMap(row => parse311(row)) // Parse
            .filter(r => r.id != null && r.incidentAddress != "") // Avoid not regular entries
            .cache()

          val rddCrimes = cleanRddCalls
            .map(r => ((r.incidentAddress, r.city, r.problemType, r.agency), 1))
            .reduceByKey(_ + _)
            .map(r => ((r._1._1, r._1._2), (r._1._3, r._1._4, r._2)))
            .groupByKey()
            .mapValues(_.toSeq)

          cleanRddCalls
            .map(r => ((r.incidentAddress, r.city), 1))
            .reduceByKey(_ + _) // Counting same problems for incident address
            .join(rddCrimes)
            .map(r => ((r._1, r._2._1), r._2._2))
            .sortBy(_._1._2, ascending = false)
            .toDF().write.format("json").mode(SaveMode.Overwrite)
            .save(Commons.getDatasetPath(writeMode, outputDir))

        case "y" =>
          println("✅ YES OPT")
          outputDir = "/output/YesOpt"

          val cleanRddCalls = rddCalls
            .filter(row => row != header) // Remove header
            .flatMap(row => parse311(row)) // Parse
            .filter(r => r.id != null && r.incidentAddress != "") // Avoid not regular entries
            .cache()

          cleanRddCalls
            // Mappa ogni riga alla chiave finale (incidentAddress, city)
            // Il valore è una tupla: (count=1, map con il tipo problema)
            .map( r => ((r.incidentAddress, r.city), (1, Map((r.problemType, r.agency) -> 1))))
            // aggregateByKey: un solo shuffle al posto di reduceByKey + map + groupByKey + join
            // zeroValue: contatore a 0 e mappa vuota
            .aggregateByKey((0, Map.empty[(String, String), Int]))(
              // seqOp: aggiorna l'accumulatore dentro ogni partition (no rete)
              seqOp = {
                case ((totalCnt, crimes), (cnt, newCrimes)) =>
                  val merged = newCrimes.foldLeft(crimes) { case (acc, (k, v)) =>
                    acc + (k -> (acc.getOrElse(k, 0) + v))
                  }
                  (totalCnt + cnt, merged)
              },
              // combOp: unisce accumulatori di partition diverse (shuffle)
              combOp = {
                case ((cnt1, crimes1), (cnt2, crimes2)) =>
                  val merged = crimes2.foldLeft(crimes1) { case (acc, (k, v)) =>
                    acc + (k -> (acc.getOrElse(k, 0) + v))
                  }
                  (cnt1 + cnt2, merged)
              }
            )
            .mapValues { case (totalCount, crimesMap) =>
              val crimeSeq = crimesMap.map { case ((pType, agency), cnt) =>
                (pType, agency, cnt)
              }.toSeq
              (totalCount, crimeSeq)
            }
            .map(r => ((r._1, r._2._1), r._2._2))
            .sortBy(_._1._2, ascending = false)
            .toDF().write.format("json").mode(SaveMode.Overwrite)
            .save(Commons.getDatasetPath(writeMode, outputDir))

        case _ =>
          println("No Optimised option is specified")
      }
    }
    finally {
      spark.stop()
    }
  }

}
