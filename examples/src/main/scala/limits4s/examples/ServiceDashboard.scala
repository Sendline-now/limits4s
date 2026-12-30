package limits4s.examples

import metrics4s.grafana.{Dashboard, ServiceFilter}

import limits4s.grafana.LimitDashboard

object ServiceDashboard:
  val dashboard: Dashboard =
    Dashboard("shop-api", "Shop API", "shop", ServiceFilter.regex("shop-api.*"))(LimitDashboard.rows*)
