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
package com.snowplowanalytics.snowplow.enrich.common.enrichments

import cats.Id

import org.specs2.matcher.EitherMatchers
import org.specs2.mutable.Specification

import com.snowplowanalytics.snowplow.badrows.BadRow

import com.snowplowanalytics.snowplow.enrich.common.adapters.RawEvent
import com.snowplowanalytics.snowplow.enrich.common.outputs.EnrichedEvent

/**
 * Pins the atomic field limits that Pragmatik raised above the upstream defaults
 * (upstream: page_url and page_referrer 4096, mkt_clickid 128).
 * If a merge from upstream resets them, production events start landing in the bad stream.
 */
class AtomicFieldsLengthValidatorSpec extends Specification with EitherMatchers {
  import AtomicFieldsLengthValidatorSpec._

  "AtomicFieldsLengthValidator" should {
    "accept page_url at the Pragmatik limit" >> accepts(pageUrl)
    "reject page_url one character over the Pragmatik limit" >> rejects(pageUrl)
    "accept page_referrer at the Pragmatik limit" >> accepts(pageReferrer)
    "reject page_referrer one character over the Pragmatik limit" >> rejects(pageReferrer)
    "accept mkt_clickid at the Pragmatik limit" >> accepts(mktClickId)
    "reject mkt_clickid one character over the Pragmatik limit" >> rejects(mktClickId)
  }

  private def accepts(field: RaisedLimit) =
    validate(field.set, field.limit) must beRight

  private def rejects(field: RaisedLimit) =
    validate(field.set, field.limit + 1) must beLeft.like { case badRow: BadRow.EnrichmentFailures =>
      badRow.failure.messages.toList.map(_.message.toString) must contain(
        contain(s"Field ${field.name} longer than maximum allowed size ${field.limit}")
      )
    }
}

object AtomicFieldsLengthValidatorSpec {
  import EnrichmentManagerSpec.{api, context, processor, source}

  final case class RaisedLimit(
    name: String,
    limit: Int,
    set: (EnrichedEvent, String) => Unit
  )

  val pageUrl = RaisedLimit("page_url", 10000, _.page_url = _)
  val pageReferrer = RaisedLimit("page_referrer", 10000, _.page_referrer = _)
  val mktClickId = RaisedLimit("mkt_clickid", 5000, _.mkt_clickid = _)

  private val rawEvent = RawEvent(api, Map.empty, None, source, context)

  def validate(set: (EnrichedEvent, String) => Unit, length: Int): Either[BadRow, Unit] = {
    val event = new EnrichedEvent
    set(event, "a" * length)
    AtomicFieldsLengthValidator.validate[Id](event, rawEvent, processor, acceptInvalid = false, ())
  }
}
