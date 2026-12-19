ThisBuild / organization := "newspipe"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "3.3.4"

lazy val root = (project in file("."))
  .settings(
    name := "newspipe-queue",
    libraryDependencies ++= Seq(
      "newspipe" %% "newspipe-runtime-contract" % "0.1.0",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Test / fork := true
  )
