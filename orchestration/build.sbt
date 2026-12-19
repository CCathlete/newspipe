ThisBuild / organization := "newspipe"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "3.3.4"

// The pipeline plugins pull Spark/Delta Scala 2.13 artifacts (used from Scala 3
// via CrossVersion.for3Use2_13) and with them scala-xml_2.13. ScalaTest pulls
// scala-xml_3, which would clash on cross-version suffix; exclude it so the
// binary-compatible scala-xml_2.13 satisfies both (same fix as the pipelines).
ThisBuild / excludeDependencies += ExclusionRule("org.scala-lang.modules", "scala-xml_3")

lazy val root = (project in file("."))
  .settings(
    name := "newspipe-orchestration",
    libraryDependencies ++= Seq(
      "newspipe" %% "newspipe-runtime-contract" % "0.1.0",
      "newspipe" %% "newspipe-queue" % "0.1.0",
      "newspipe" %% "newspipe-spark-runtime" % "0.1.0",
      "newspipe" %% "newspipe-logger" % "0.1.0",
      "newspipe" %% "newspipe-ingestion" % "0.2.0-SNAPSHOT",
      "newspipe" %% "newspipe-enrichment" % "0.2.0-SNAPSHOT",
      "ch.qos.logback" % "logback-classic" % "1.5.8",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Test / fork := true,
    // The orchestrator hosts Spark, so `sbt run` needs a forked JVM with the
    // same module opens the pipeline builds use; without them Spark startup
    // dies with IllegalAccessError on sun.nio.ch under JDK 17+.
    run / fork := true,
    run / javaOptions ++= Seq(
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.regex=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    )
  )
