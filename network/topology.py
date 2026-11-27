
from mininet.net import Mininet
from mininet.node import RemoteController, OVSSwitch
from mininet.cli import CLI
from mininet.log import setLogLevel, info
from mininet.link import TCLink


def create_topology():

    net = Mininet(
        controller=None,
        switch=OVSSwitch,
        link=TCLink,
        autoSetMacs=True
    )

    info("*** Adding remote controller\n")

    net.addController(
        "c0",
        controller=RemoteController,
        ip="127.0.0.1",
        port=6653
    )

    info("*** Adding switches\n")

    s1 = net.addSwitch(
        "s1",
        dpid="0000000000000001",
        protocols="OpenFlow13"
    )

    s2 = net.addSwitch(
        "s2",
        dpid="0000000000000002",
        protocols="OpenFlow13"
    )

    s3 = net.addSwitch(
        "s3",
        dpid="0000000000000003",
        protocols="OpenFlow13"
    )

    s4 = net.addSwitch(
        "s4",
        dpid="0000000000000004",
        protocols="OpenFlow13"
    )

    info("*** Adding hosts\n")

    h1 = net.addHost(
        "h1",
        ip="10.0.0.1/24"
    )

    h2 = net.addHost(
        "h2",
        ip="10.0.0.2/24"
    )

    h3 = net.addHost(
        "h3",
        ip="10.0.0.3/24"
    )

    info("*** Creating diamond topology\n")

    # Client connection
    net.addLink(h1, s1)

    # Diamond paths
    net.addLink(s1, s2)
    net.addLink(s1, s3)
    net.addLink(s2, s4)
    net.addLink(s3, s4)

    # Backup server connections
    net.addLink(s4, h2)
    net.addLink(s4, h3)

    info("*** Starting network\n")

    net.start()

    info("*** Configuring static ARP entries\n")

    net.staticArp()

    info("*** Network is ready\n")

    info("*** Client: h1 - 10.0.0.1\n")
    info("*** Server 1: h2 - 10.0.0.2\n")
    info("*** Server 2: h3 - 10.0.0.3\n")

    info("*** Entering Mininet CLI\n")

    CLI(net)

    info("*** Stopping network\n")

    net.stop()


if __name__ == "__main__":

    setLogLevel("info")

    create_topology()
