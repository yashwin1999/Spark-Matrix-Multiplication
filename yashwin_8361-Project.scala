// Databricks notebook source
// MAGIC %md
// MAGIC **Part 1
// MAGIC Matrix Multiplication of Coordinate Matrices**

// COMMAND ----------

val M = Array(Array(1.0, 2.0), Array(3.0, 4.0))
val N = Array(Array(5.0, 6.0), Array(7.0, 8.0))

val M_RDD_Small = sc.parallelize(M.zipWithIndex.flatMap { case (row, i) => row.zipWithIndex.map { case (value, j) => ((i.toInt, j.toInt), value) } })
val N_RDD_Small = sc.parallelize(N.zipWithIndex.flatMap { case (row, i) => row.zipWithIndex.map { case (value, j) => ((i.toInt, j.toInt), value) } })

//implementation using cogroup

def COOMatrixMultiply(M: RDD[((Int, Int), Double)], N: RDD[((Int, Int), Double)]): RDD[((Int, Int), Double)] = {
  val M_mapped = M.map { case ((i, j), v) => (j, (i, v)) }
  val N_mapped = N.map { case ((j, k), v) => (j, (k, v)) }
  
  M_mapped.cogroup(N_mapped).flatMap { case (_, (mVals, nVals)) =>
      for {
        (i, v1) <- mVals
        (k, v2) <- nVals
      } yield ((i, k), v1 * v2)
    }.reduceByKey(_ + _)
}

// implementation usign join

// def COOMatrixMultiply(M: RDD[((Int, Int), Double)], N: RDD[((Int, Int), Double)]): RDD[((Int, Int), Double)] = {
//   val M_mapped = M.map { case ((i, j), v) => (j, (i, v)) }
//   val N_mapped = N.map { case ((j, k), v) => (j, (k, v)) }

//   M_mapped.join(N_mapped)
//     .map { case (_, ((i, v1), (k, v2))) => ((i, k), v1 * v2) }
//     .reduceByKey(_ + _)
// }

val R_RDD_Coo = COOMatrixMultiply(M_RDD_Small, N_RDD_Small)
R_RDD_Coo.collect.foreach(println)

// COMMAND ----------

// MAGIC %md
// MAGIC **Part 2
// MAGIC Matrix Multiplication of Block Matrices**

// COMMAND ----------

def toBlockMatrix(matrix: RDD[((Int, Int), Double)], blockSize: Int): RDD[((Int, Int), Array[Double])] = {
  matrix.map { case ((i, j), value) =>
    ((i / blockSize, j / blockSize), Array.fill(blockSize * blockSize)(0.0).updated(i % blockSize * blockSize + (j % blockSize), value))
  }
  .reduceByKey((a, b) => a.zip(b).map { case (x, y) => x + y })
}

//implementation using cogroup
def BlockMatrixMultiply(M: RDD[((Int, Int), Array[Double])], N: RDD[((Int, Int), Array[Double])], blockSize: Int): RDD[((Int, Int), Array[Double])] = {
  val M_mapped = M.map { case ((i, j), block) => (j, (i, block)) }
  val N_mapped = N.map { case ((j, k), block) => (j, (k, block)) }
  M_mapped.cogroup(N_mapped)
    .flatMap { case (_, (mBlocks, nBlocks)) =>
      for {
        (i, mBlock) <- mBlocks
        (k, nBlock) <- nBlocks
      } yield ((i, k), multiplyBlocks(mBlock, nBlock, blockSize))
    }
    .reduceByKey((b1, b2) => b1.zip(b2).map { case (x, y) => x + y })
}

// implementation usign join
// def BlockMatrixMultiply(
//   M: RDD[((Int, Int), Array[Double])], 
//   N: RDD[((Int, Int), Array[Double])], 
//   blockSize: Int
// ): RDD[((Int, Int), Array[Double])] = {
  
//   val M_mapped = M.map { case ((i, j), block) => (j, (i, block)) }
//   val N_mapped = N.map { case ((j, k), block) => (j, (k, block)) }

//   M_mapped.join(N_mapped)
//     .map { case (_, ((i, mBlock), (k, nBlock))) => 
//       ((i, k), multiplyBlocks(mBlock, nBlock, blockSize))
//     }
//     .reduceByKey((b1, b2) => b1.zip(b2).map { case (x, y) => x + y }) // Sum the results
// }

def multiplyBlocks(A: Array[Double], B: Array[Double], size: Int): Array[Double] = {
  val result = Array.fill(size * size)(0.0)
  for (i <- 0 until size; j <- 0 until size; k <- 0 until size) {
    result(i * size + j) += A(i * size + k) * B(k * size + j)
  }
  result
}

val A_Coordinate: RDD[((Int, Int), Double)] = sc.parallelize(Seq(
  ((0, 0), 1.0), ((0, 1), 2.0), ((0, 2), 0.0), ((0, 3), 1.0),
  ((1, 0), 0.0), ((1, 1), 1.0), ((1, 2), 2.0), ((1, 3), 0.0),
  ((2, 0), 2.0), ((2, 1), 0.0), ((2, 2), 1.0), ((2, 3), 2.0),
  ((3, 0), 1.0), ((3, 1), 2.0), ((3, 2), 0.0), ((3, 3), 1.0)
))

val B_Coordinate: RDD[((Int, Int), Double)] = sc.parallelize(Seq(
  ((0, 0), 0.0), ((0, 1), 2.0), ((0, 2), 1.0), ((0, 3), 0.0),
  ((1, 0), 1.0), ((1, 1), 0.0), ((1, 2), 2.0), ((1, 3), 1.0),
  ((2, 0), 2.0), ((2, 1), 1.0), ((2, 2), 0.0), ((2, 3), 2.0),
  ((3, 0), 1.0), ((3, 1), 2.0), ((3, 2), 1.0), ((3, 3), 0.0)
))

val blockSize = 2
val M_RDD_Block = toBlockMatrix(A_Coordinate, blockSize)
val N_RDD_Block = toBlockMatrix(B_Coordinate, blockSize)

val R_RDD_Block = BlockMatrixMultiply(M_RDD_Block, N_RDD_Block, blockSize)
R_RDD_Block.collect().foreach { case ((blockRow, blockCol), array) =>
  println(s"(($blockRow,$blockCol),[${array.mkString(", ")}])")
}


// COMMAND ----------

// MAGIC %md
// MAGIC **Bonus**

// COMMAND ----------

// Generate coordinate matrices of dimension 16384x16384
import scala.util.Random

val matrixSize = 16384

def generateSparseMatrix(size: Int): RDD[((Int, Int), Double)] = {
  val numElements = math.max(1, (size * size ).toLong)
  val numPartitions = 10
  sc.parallelize(0L until numElements, numPartitions)
    .map { _ =>
      val i = Random.nextInt(size)
      val j = Random.nextInt(size)
      ((i, j), ((i + j) % 2).toDouble)
    }
    .partitionBy(new org.apache.spark.HashPartitioner(numPartitions))
}

val M_RDD_Coo_large = generateSparseMatrix(matrixSize).persist
val N_RDD_Coo_large = generateSparseMatrix(matrixSize).persist

// println(M_RDD_Coo_large.count())


// COMMAND ----------

// MAGIC %md
// MAGIC **Co-ordinate Matrix multiplication function for large matrix**

// COMMAND ----------


val R_RDD_Coo_large = COOMatrixMultiply(M_RDD_Coo_large, N_RDD_Coo_large)

// println("Coordinate Matrix Multiplication Result:")
// println(R_RDD_Coo_large.count())
// R_RDD_Coo_large.collect.foreach(println)
// println(R_RDD_Coo_large.first())

// COMMAND ----------

// MAGIC %md
// MAGIC **Block Matrix multiplication function for large matrix**

// COMMAND ----------

// Convert the coordinate matrices to block matrices using the function that you have written earlier. You should change the block size to 8*8
val blockSize = 8

val M_RDD_Block_large = toBlockMatrix(M_RDD_Coo_large, blockSize)
val N_RDD_Block_large = toBlockMatrix(N_RDD_Coo_large, blockSize)

val R_RDD_Block_large = BlockMatrixMultiply(M_RDD_Block_large, N_RDD_Block_large, blockSize)

// println("Block Matrix Multiplication Result:")
// R_RDD_Block_large.take(1).foreach { case ((i, j), block) =>
//   println(s"Block ($i, $j): " + block.mkString(", "))
// }
