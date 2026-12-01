/*
 * Copyright (c) 2026 Pragmatik. All rights reserved.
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

import cats.implicits._

import cats.effect.IO
import cats.effect.testing.specs2.CatsEffect

import org.specs2.mutable.Specification

import com.snowplowanalytics.snowplow.enrich.common.fs2.config.io.BlobStorageClients
import com.snowplowanalytics.snowplow.enrich.common.fs2.config.io.BlobStorageClients.AzureStorage

class MainSpec extends Specification with CatsEffect {

  private def startClients(conf: BlobStorageClients): IO[Either[Throwable, Int]] =
    Main.createBlobStorageClient(conf).sequence.use(clients => IO.pure(clients.size)).attempt

  "createBlobStorageClient" should {
    "create no cloud clients when none is requested" in {
      startClients(BlobStorageClients(gcs = false, s3 = false, azureStorage = None)).map(_ must beRight(0))
    }

    "fail at startup when the S3 client is requested" in {
      startClients(BlobStorageClients(gcs = false, s3 = true, azureStorage = None)).map(_ must beLeft.like {
        case e: IllegalArgumentException => e.getMessage must contain("s3")
      })
    }

    "fail at startup when the GCS client is requested" in {
      startClients(BlobStorageClients(gcs = true, s3 = false, azureStorage = None)).map(_ must beLeft.like {
        case e: IllegalArgumentException => e.getMessage must contain("gcs")
      })
    }

    "fail at startup when the Azure storage client is requested" in {
      val azure = AzureStorage(List(AzureStorage.Account(name = "account", auth = None)))
      startClients(BlobStorageClients(gcs = false, s3 = false, azureStorage = Some(azure))).map(_ must beLeft.like {
        case e: IllegalArgumentException => e.getMessage must contain("azureStorage")
      })
    }
  }
}
