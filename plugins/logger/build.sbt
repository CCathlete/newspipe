ThisBuild / organization := "newspipe"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "3.3.4"

lazy val root = (project in file("."))
  .settings(
    name := "newspipe-logger",
    libraryDependencies ++= Seq(
      "newspipe" %% "newspipe-runtime-contract" % "0.1.0",
      "io.grpc" % "grpc-netty-shaded" % "1.65.1",
      "io.grpc" % "grpc-stub" % "1.65.1",
      "org.xerial" % "sqlite-jdbc" % "3.46.0.0",
      "io.circe" %% "circe-core" % "0.14.10",
      "io.circe" %% "circe-generic" % "0.14.10",
      "io.circe" %% "circe-parser" % "0.14.10",
      "ch.qos.logback" % "logback-classic" % "1.5.8",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Test / fork := true
  )
