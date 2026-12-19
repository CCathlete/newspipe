package newspipe.runtime.spark

import org.scalatest.funsuite.AnyFunSuite

final class SingleSessionSpec extends AnyFunSuite:
  test("two runtimes share exactly one SparkSession"):
    val config: SparkRuntimeConfig = SparkRuntimeConfig.bounded(2, "1g")
    val first: SparkRuntime = SparkRuntime(config)
    val second: SparkRuntime = SparkRuntime(config)
    try
      assert(first.raw eq second.raw)
      assert(first.session() eq second.session())
      assert(first.session().sparkContext.applicationId == second.session().sparkContext.applicationId)
    finally first.close()
