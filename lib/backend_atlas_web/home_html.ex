defmodule BackendAtlasWeb.HomeHTML do
  @moduledoc false
  use Phoenix.Component

  import BackendAtlasWeb.LabIcons
  alias BackendAtlasWeb.{LabNavigation, Studio}

  def index(assigns) do
    ~H"""
    <div class="studio">
      <a href="#workspace" class="skip-link">Skip to labs</a>
      <Studio.bar tab={:home} />
      <main id="workspace" class="studio-main public-main" tabindex="-1">
        <div class="atlas-intro">
          <header>
            <h1>Messaging labs</h1>
            <p>
              Follow a delivery from publication to a durable business effect. Run a Broadway consumer against a local broker, or explore failure modes in the simulator.
            </p>
            <a class="public-action" href={LabNavigation.path(:brokers)}>
              Open Broadway labs <.icon name={:arrow} size={18} />
            </a>
          </header>
          <figure class="atlas-trace" aria-labelledby="trace-title">
            <figcaption id="trace-title">Reservation fixture <span>10 deliveries</span></figcaption>
            <ol>
              <li class="trace-applied"><strong>08</strong><span>Apply</span></li>
              <li class="trace-duplicate"><strong>01</strong><span>Deduplicate</span></li>
              <li class="trace-invalid"><strong>01</strong><span>Quarantine</span></li>
            </ol>
            <div class="trace-strip" aria-hidden="true"></div>
            <p>
              <.icon name={:database} size={18} /> Eight reservations after the first commit sequence
            </p>
          </figure>
        </div>

        <section class="public-section" aria-labelledby="simulators-title">
          <header class="public-section-heading">
            <h2 id="simulators-title">Simulation labs</h2>
            <span>Portuguese walkthroughs</span>
          </header>
          <div class="atlas-directory">
            <a href={LabNavigation.path(:capacity)}>
              <.icon name={:activity} size={26} />
              <h3>Throughput</h3>
              <p>Adjust arrival rates and worker capacity. Watch the backlog grow and drain.</p>
              <span>Open simulator <.icon name={:arrow} size={16} /></span>
            </a>
            <a href={LabNavigation.path(:overview)}>
              <.icon name={:layers} size={26} />
              <h3>Failure modes</h3>
              <p>Interrupt a delivery and trace replay, redelivery and quarantine across services.</p>
              <span>Trace a failure <.icon name={:arrow} size={16} /></span>
            </a>
            <a href={LabNavigation.path(:distribution)}>
              <.icon name={:fork} size={26} />
              <h3>Distribution</h3>
              <p>Explore exchanges, queues and partitions. Follow a message to its destination.</p>
              <span>Follow a route <.icon name={:arrow} size={16} /></span>
            </a>
          </div>
        </section>
      </main>
    </div>
    """
  end
end
