
from collections import defaultdict, deque

from os_ken.base import app_manager
from os_ken.controller import ofp_event
from os_ken.controller.handler import (
    CONFIG_DISPATCHER,
    MAIN_DISPATCHER,
    set_ev_cls
)
from os_ken.ofproto import ofproto_v1_3
from os_ken.lib.packet import packet, ethernet
from os_ken.topology import event
from os_ken.topology.api import get_link


class DistributedBackupController(app_manager.OSKenApp):

    OFP_VERSIONS = [ofproto_v1_3.OFP_VERSION]

    def __init__(self, *args, **kwargs):
        super(DistributedBackupController, self).__init__(
            *args, **kwargs
        )

        self.mac_to_port = defaultdict(dict)
        self.graph = defaultdict(list)

        self.logger.info("Distributed Backup Controller started")

    @set_ev_cls(ofp_event.EventOFPSwitchFeatures,
                CONFIG_DISPATCHER)
    def switch_features_handler(self, ev):

        datapath = ev.msg.datapath
        ofproto = datapath.ofproto
        parser = datapath.ofproto_parser

        match = parser.OFPMatch()

        actions = [
            parser.OFPActionOutput(
                ofproto.OFPP_CONTROLLER,
                ofproto.OFPCML_NO_BUFFER
            )
        ]

        self.add_flow(
            datapath,
            0,
            match,
            actions
        )

        self.logger.info(
            "Switch %s connected",
            datapath.id
        )

    def add_flow(self, datapath, priority, match, actions):

        ofproto = datapath.ofproto
        parser = datapath.ofproto_parser

        instructions = [
            parser.OFPInstructionActions(
                ofproto.OFPIT_APPLY_ACTIONS,
                actions
            )
        ]

        mod = parser.OFPFlowMod(
            datapath=datapath,
            priority=priority,
            match=match,
            instructions=instructions
        )

        datapath.send_msg(mod)

    @set_ev_cls(event.EventSwitchEnter)
    @set_ev_cls(event.EventLinkAdd)
    @set_ev_cls(event.EventLinkDelete)
    def topology_change_handler(self, ev):

        self.graph.clear()

        links = get_link(self, None)

        for link in links:

            src = link.src.dpid
            dst = link.dst.dpid

            self.graph[src].append(
                (dst, link.src.port_no, link.dst.port_no)
            )

            self.graph[dst].append(
                (src, link.dst.port_no, link.src.port_no)
            )

        self.logger.info("Network topology updated")

    def shortest_path(self, source, destination):

        queue = deque([[source]])
        visited = {source}

        while queue:

            path = queue.popleft()
            current = path[-1]

            if current == destination:
                return path

            for neighbor, _, _ in self.graph[current]:

                if neighbor not in visited:

                    visited.add(neighbor)
                    queue.append(path + [neighbor])

        return None

    def get_output_port(self, current, next_switch):

        for neighbor, out_port, _ in self.graph[current]:

            if neighbor == next_switch:
                return out_port

        return None

    def get_input_port(self, current, previous_switch):

        for neighbor, _, in_port in self.graph[current]:

            if neighbor == previous_switch:
                return in_port

        return None

    @set_ev_cls(ofp_event.EventOFPPacketIn, MAIN_DISPATCHER)
    def packet_in_handler(self, ev):

        msg = ev.msg
        datapath = msg.datapath

        dpid = datapath.id
        ofproto = datapath.ofproto
        parser = datapath.ofproto_parser

        in_port = msg.match['in_port']

        pkt = packet.Packet(msg.data)
        eth = pkt.get_protocol(ethernet.ethernet)

        if eth is None:
            return

        dst = eth.dst
        src = eth.src

        if eth.ethertype == 0x88cc:
            return

        self.mac_to_port[dpid][src] = in_port

        if dst in self.mac_to_port[dpid]:

            out_port = self.mac_to_port[dpid][dst]

        else:

            out_port = ofproto.OFPP_FLOOD

            destination_switch = None

            for switch, hosts in self.mac_to_port.items():

                if dst in hosts:
                    destination_switch = switch
                    break

            if destination_switch is not None:

                path = self.shortest_path(
                    dpid,
                    destination_switch
                )

                if path:

                    self.logger.info(
                        "Selected path: %s",
                        path
                    )

                    if len(path) > 1:

                        out_port = self.get_output_port(
                            dpid,
                            path[1]
                        )

        actions = [
            parser.OFPActionOutput(out_port)
        ]

        if out_port != ofproto.OFPP_FLOOD:

            match = parser.OFPMatch(
                in_port=in_port,
                eth_src=src,
                eth_dst=dst
            )

            self.add_flow(
                datapath,
                10,
                match,
                actions
            )

        data = None

        if msg.buffer_id == ofproto.OFP_NO_BUFFER:
            data = msg.data

        out = parser.OFPPacketOut(
            datapath=datapath,
            buffer_id=msg.buffer_id,
            in_port=in_port,
            actions=actions,
            data=data
        )

        datapath.send_msg(out)
