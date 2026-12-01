/*
 * Copyright (c) 2022 Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Apache License Version 2.0,
 * and you may not use this file except in compliance with the Apache License Version 2.0.
 * You may obtain a copy of the Apache License Version 2.0 at http://www.apache.org/licenses/LICENSE-2.0.
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the Apache License Version 2.0 is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the Apache License Version 2.0 for the specific language governing permissions and limitations there under.
 */

package com.snowplowanalytics.snowplow.enrich.kafka

import java.util.concurrent.Executors

import scala.concurrent.ExecutionContext

import cats.{Applicative, Parallel}
import cats.implicits._

import cats.effect.{ExitCode, IO, IOApp}
import cats.effect.kernel.Resource

import fs2.kafka.CommittableConsumerRecord

import com.snowplowanalytics.snowplow.enrich.common.fs2.Run
import com.snowplowanalytics.snowplow.enrich.common.fs2.config.io.BlobStorageClients
import com.snowplowanalytics.snowplow.enrich.common.fs2.io.Clients.Client

import com.snowplowanalytics.snowplow.enrich.kafka.generated.BuildInfo

object Main extends IOApp {

  // Kafka records must not exceed 1MB
  private val MaxRecordSize = 1000000

  // Resource-managed blocking ExecutionContext for I/O operations
  private val executionContextResource: Resource[IO, ExecutionContext] =
    Resource
      .make(IO {
        val poolSize = math.max(2, Runtime.getRuntime.availableProcessors())
        Executors.newFixedThreadPool(poolSize)
      })(pool =>
        IO.blocking {
          pool.shutdown()
          val terminated = pool.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)
          if (!terminated) {
            pool.shutdownNow()
          }
          ()
        }
      )
      .map(ExecutionContext.fromExecutorService)

  def run(args: List[String]): IO[ExitCode] =
    executionContextResource.use { blockingEC =>
      Run.run[IO, CommittableConsumerRecord[IO, String, Array[Byte]]](
        args,
        BuildInfo.name,
        BuildInfo.version,
        BuildInfo.description,
        blockingEC,
        cliConfig => IO.pure(cliConfig),
        (input, _) => Source.init[IO](input),
        out => Sink.initAttributed(out),
        out => Sink.initAttributed(out),
        out => Sink.init(out),
        checkpoint,
        createBlobStorageClient,
        _.record.value,
        MaxRecordSize,
        None,
        None
      )
    }

  private def checkpoint[F[_]: Applicative: Parallel](records: List[CommittableConsumerRecord[F, String, Array[Byte]]]): F[Unit] =
    if (records.isEmpty) Applicative[F].unit
    else
      records
        .groupBy(_.record.partition)
        .mapValues(_.maxBy(_.record.offset))
        .values
        .toList
        .parTraverse_(_.offset.commit)

  /**
   * This build is cloud agnostic and ships no cloud blob storage clients:
   * enrichment assets are fetched over HTTP(S) only.
   * Fail at startup rather than silently ignore a config that asks for one.
   */
  private[kafka] def createBlobStorageClient(conf: BlobStorageClients): List[Resource[IO, Client[IO]]] = {
    val requested = List(
      if (conf.gcs) Some("gcs") else None,
      if (conf.s3) Some("s3") else None,
      conf.azureStorage.map(_ => "azureStorage")
    ).flatten

    if (requested.isEmpty) Nil
    else
      List(
        Resource.eval(
          IO.raiseError[Client[IO]](
            new IllegalArgumentException(
              s"blobStorage clients are not available in this build: ${requested.mkString(", ")}. " +
                "Remove them from the config and serve enrichment assets over HTTP(S)."
            )
          )
        )
      )
  }
}
