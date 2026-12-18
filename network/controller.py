"""OS-Ken OpenFlow 1.3 controller for the explicit diamond topology."""

from pathlib import Path
import sys
import time

from os_ken.base import app_manager
from os_ken.controller import ofp_event
from os_ken.controller.handler import CONFIG_DISPATCHER, DEAD_DISPATCHER, MAIN_DISPATCHER, set_ev_cls
from os_ken.ofproto import ofproto_v1_3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from network.routing import HOSTS, forwarding_table, graph_for, shortest_path


class DistributedBackupController(app_manager.OSKenApp):
    OFP_VERSIONS = [ofproto_v1_3.OFP_VERSION]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.datapaths = {}
        self.ready = set()
        self.down_ports = set()
        self.last_table = {}

    def install_flow(self, datapath, priority, match, out_port):
        parser, ofproto = datapath.ofproto_parser, datapath.ofproto
        actions = [] if out_port is None else [parser.OFPActionOutput(out_port)]
        instructions = [parser.OFPInstructionActions(ofproto.OFPIT_APPLY_ACTIONS, actions)]
        datapath.send_msg(parser.OFPFlowMod(
            datapath=datapath, priority=priority, match=match,
            command=ofproto.OFPFC_ADD, instructions=instructions,
        ))

    def update_routes(self, reason):
        started = time.perf_counter()
        connected = self.ready & self.datapaths.keys()
        table = forwarding_table(connected, self.down_ports)
        for (dpid, mac), port in table.items():
            # OFPFC_ADD replaces an identical match + priority, including stale
            # output ports. A disconnected destination gets an explicit drop.
            if (dpid, mac) not in self.last_table or self.last_table[dpid, mac] != port:
                datapath = self.datapaths[dpid]
                self.install_flow(datapath, 10, datapath.ofproto_parser.OFPMatch(eth_dst=mac), port)
        self.last_table = table
        graph = graph_for(connected, self.down_ports)
        for host in ("h2", "h3"):
            _, _, destination, host_port = HOSTS[host]
            path = None
            if (1 in connected and destination in connected
                    and (1, HOSTS["h1"][3]) not in self.down_ports
                    and (destination, host_port) not in self.down_ports):
                path = shortest_path(graph, 1, destination)
            self.logger.info("%s: h1 -> %s path: %s", reason, host,
                             " -> ".join(f"s{node}" for node in path) if path else "unreachable")
        self.logger.info("Route calculation + flow dispatch: %.3f ms",
                         (time.perf_counter() - started) * 1000)

    @set_ev_cls(ofp_event.EventOFPSwitchFeatures, CONFIG_DISPATCHER)
    def switch_features_handler(self, ev):
        datapath = ev.msg.datapath
        self.datapaths[datapath.id] = datapath
        self.ready.discard(datapath.id)
        self.down_ports = {entry for entry in self.down_ports if entry[0] != datapath.id}
        self.last_table = {key: port for key, port in self.last_table.items() if key[0] != datapath.id}
        parser, ofproto = datapath.ofproto_parser, datapath.ofproto
        # Remove old flows after controller/switch reconnect. Unknown traffic
        # drops (no flooding around the diamond); Mininet installs static ARP.
        datapath.send_msg(parser.OFPFlowMod(
            datapath=datapath, command=ofproto.OFPFC_DELETE, table_id=ofproto.OFPTT_ALL,
            out_port=ofproto.OFPP_ANY, out_group=ofproto.OFPG_ANY, match=parser.OFPMatch(),
        ))
        self.install_flow(datapath, 0, parser.OFPMatch(), None)
        datapath.send_msg(parser.OFPPortDescStatsRequest(datapath, 0))
        self.update_routes(f"switch s{datapath.id} connected")

    def record_port(self, datapath, port, deleted=False):
        ofproto = datapath.ofproto
        entry = (datapath.id, port.port_no)
        down = deleted or bool(port.state & ofproto.OFPPS_LINK_DOWN or port.config & ofproto.OFPPC_PORT_DOWN)
        if down:
            self.down_ports.add(entry)
        else:
            self.down_ports.discard(entry)

    @set_ev_cls(ofp_event.EventOFPPortDescStatsReply, [CONFIG_DISPATCHER, MAIN_DISPATCHER])
    def port_description_handler(self, ev):
        datapath = ev.msg.datapath
        if self.datapaths.get(datapath.id) is not datapath:
            return
        for port in ev.msg.body:
            self.record_port(datapath, port)
        if not ev.msg.flags & datapath.ofproto.OFPMPF_REPLY_MORE:
            self.ready.add(datapath.id)
            self.update_routes(f"switch s{datapath.id} ready")

    @set_ev_cls(ofp_event.EventOFPPortStatus, MAIN_DISPATCHER)
    def port_status_handler(self, ev):
        datapath, port = ev.msg.datapath, ev.msg.desc
        if self.datapaths.get(datapath.id) is not datapath:
            return
        self.record_port(datapath, port, ev.msg.reason == datapath.ofproto.OFPPR_DELETE)
        self.update_routes(f"s{datapath.id} port {port.port_no} "
                           f"{'down' if (datapath.id, port.port_no) in self.down_ports else 'up'}")

    @set_ev_cls(ofp_event.EventOFPStateChange, DEAD_DISPATCHER)
    def disconnect_handler(self, ev):
        datapath = ev.datapath
        if self.datapaths.get(datapath.id) is datapath:
            del self.datapaths[datapath.id]
            self.ready.discard(datapath.id)
            self.update_routes(f"switch s{datapath.id} disconnected")
