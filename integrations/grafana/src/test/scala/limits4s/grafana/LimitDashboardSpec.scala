package limits4s.grafana

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

final class LimitDashboardSpec extends AnyWordSpec, Matchers:
  "LimitDashboard" should {
    "chart charges and refusals by limit without counting previews, and show what was decided without the store" in {
      val rendered = LimitDashboard.dashboard.render.fold(error => fail(error.toString), _.replace("""\"""", "'"))
      rendered should include("sum by (limit) (rate(limits_decisions_total{")
      rendered should include("operation='attempt', outcome='refused'")
      rendered should include("operation='attempt', outcome='allowed'")
      rendered should include("outcome=~'allowed_on_failure|refused_on_failure'")
      rendered should include("limits_store_errors_total")
      rendered should include("limits_store_duration_seconds_bucket")
    }
  }
