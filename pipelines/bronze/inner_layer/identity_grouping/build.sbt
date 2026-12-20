ThisBuild / organization := "newspipe"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "3.3.4"

ThisBuild / excludeDependencies += ExclusionRule("org.scala-lang.modules", "scala-xml_3")

lazy val root = (project in file("."))
  .settings(
    name := "newspipe-identity-grouping",
    libraryDependencies ++= Seq(
      "newspipe" %% "newspipe-runtime-contract" % "0.1.0",
      ("org.apache.spark" %% "spark-sql" % "3.5.1" % Provided).cross(CrossVersion.for3Use2_13),
      ("org.apache.hadoop" % "hadoop-aws" % "3.3.4" % Provided),
      ("io.delta" %% "delta-spark" % "3.1.0").cross(CrossVersion.for3Use2_13),
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    )
  )
