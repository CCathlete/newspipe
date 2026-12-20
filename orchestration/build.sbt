ThisBuild / organization := "newspipe"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "3.3.4"

// The pipeline plugins pull Spark/Delta Scala 2.13 artifacts (used from Scala 3
// via CrossVersion.for3Use2_13) and with them scala-xml_2.13. ScalaTest pulls
// scala-xml_3, which would clash on cross-version suffix; exclude it so the
// binary-compatible scala-xml_2.13 satisfies both (same fix as the pipelines).
ThisBuild / excludeDependencies += ExclusionRule("org.scala-lang.modules", "scala-xml_3")

// JVM module opens Spark needs on JDK 17+; shared by `sbt run` and the launcher.
lazy val sparkModuleOpens: Seq[String] = Seq(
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
      "newspipe" %% "newspipe-identity-grouping" % "0.1.0",
      "newspipe" %% "newspipe-to-silver" % "0.1.0",
      "ch.qos.logback" % "logback-classic" % "1.5.8",
      // S3A ships Provided in the pipelines; the orchestrator hosts their one
      // JVM now, so it must carry the same jar on its runtime classpath
      // (Bronze writes to RustFS through s3a://).
      ("org.apache.hadoop" % "hadoop-aws" % "3.3.4" % Provided),
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Test / fork := true,
    // The orchestrator hosts Spark, so `sbt run` needs a forked JVM with the
    // same module opens the pipeline builds use; without them Spark startup
    // dies with IllegalAccessError on sun.nio.ch under JDK 17+.
    run / fork := true,
    run / javaOptions ++= sparkModuleOpens
  )

// One self-contained jar so `newspipe` is a single CLI without sbt at runtime.
Compile / mainClass := Some("newspipe.orchestration.Main")
assembly / mainClass := Some("newspipe.orchestration.Main")
assembly / assemblyJarName := "newspipe-orchestrator.jar"
assembly / assemblyOutputPath := baseDirectory.value / "target" / "newspipe-orchestrator.jar"
assembly / test := {}
// The pipelines' Spark and hadoop-aws jars are Provided, so assemble from the
// Compile classpath to ship them in the fat jar.
assembly / fullClasspath := (Compile / fullClasspath).value
assembly / assemblyMergeStrategy := {
  case path if path.startsWith("META-INF/services/") => MergeStrategy.concat
  case path if path.startsWith("META-INF/") => MergeStrategy.discard
  case "reference.conf" => MergeStrategy.concat
  case "application.conf" => MergeStrategy.concat
  case "module-info.class" => MergeStrategy.discard
  case path if path.startsWith("newspipe/") => MergeStrategy.deduplicate
  case _ => MergeStrategy.first
}

// Install a `newspipe` launcher on every assembly so a rebuilt orchestrator is
// immediately usable from PATH. NEWSPIPE_LAUNCHER_DIR overrides the directory.
lazy val installLauncher = taskKey[Unit]("Install the newspipe launcher into the install directory")
installLauncher := {
  val jar: java.io.File = (assembly / assemblyOutputPath).value
  val installDir: java.io.File = sys.env.get("NEWSPIPE_LAUNCHER_DIR") match {
    case Some(directory) => new java.io.File(directory)
    case None => new java.io.File(sys.props("user.home"), ".local/bin")
  }
  val launcher: java.io.File = installDir / "newspipe"
  val opens: String = sparkModuleOpens.mkString(" ")
  val logback: java.io.File = baseDirectory.value.getParentFile / "conf" / "logback.xml"
  val script: String =
    "#!/usr/bin/env bash\n" +
      "exec java " + opens + " -Dlogback.configurationFile=\"" + logback.getAbsolutePath + "\" -jar \"" + jar.getAbsolutePath + "\" \"$@\"\n"
  IO.createDirectory(installDir)
  IO.write(launcher, script)
  launcher.setExecutable(true)
  streams.value.log.info("installed newspipe launcher at " + launcher.getAbsolutePath)
}

// A consumed newspipe artifact is stale when the module's newest src/main
// source is newer than the jar published in ~/.ivy2/local. Assembly must fail
// then: it would otherwise embed old pipeline code silently (2026-12-19 run).
lazy val verifyFreshDependencies = taskKey[Unit]("Fail when a consumed newspipe artifact is older than its module sources")

def allFiles(dir: java.io.File): Seq[java.io.File] =
  Option(dir.listFiles()).toSeq.flatMap(entries => entries.toSeq.flatMap(entry => if (entry.isDirectory) allFiles(entry) else Seq(entry)))

def newestSource(module: java.io.File): Long = {
  val sources: Seq[java.io.File] = allFiles(module / "src" / "main").filter(f => f.getName.endsWith(".scala") || f.getName.endsWith(".java"))
  if (sources.isEmpty) 0L else sources.map(_.lastModified()).max
}

verifyFreshDependencies := {
  val root: java.io.File = baseDirectory.value.getParentFile
  val modules: Map[String, java.io.File] = Map(
    "newspipe-runtime-contract" -> root / "plugins" / "runtime-contract",
    "newspipe-queue" -> root / "plugins" / "queue",
    "newspipe-spark-runtime" -> root / "plugins" / "spark-runtime",
    "newspipe-logger" -> root / "plugins" / "logger",
    "newspipe-ingestion" -> root / "pipelines" / "ingestion",
    "newspipe-enrichment" -> root / "pipelines" / "enrichment"
  )
  val consumed: Seq[java.io.File] = (Compile / fullClasspath).value.map(_.data).filter { jar =>
    jar.getName.endsWith(".jar") && modules.keys.exists(name => jar.getName.startsWith(name + "_"))
  }
  val stale: Seq[String] = consumed.flatMap { jar =>
    val moduleName: String = modules.keys.find(name => jar.getName.startsWith(name + "_")).getOrElse("")
    if (newestSource(modules(moduleName)) > jar.lastModified()) Some(moduleName) else None
  }.distinct
  if (stale.nonEmpty)
    sys.error("stale local artifacts for " + stale.mkString(", ") + ": run `sbt publishLocal` in each module or `scripts/build-newspipe.sh` before assembling")
  else streams.value.log.info("local newspipe artifacts are newer than their module sources")
}

// Extend the existing assembly task with a dependency on the freshness guard
// and the launcher install; the right-hand `assembly` is the previous
// definition, so there is no cycle.
assembly := assembly.dependsOn(verifyFreshDependencies, installLauncher).value
