#
# Copyright (C) 2006-2019  Nexedi SA
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU General Public License
# as published by the Free Software Foundation; either version 2
# of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from neo import *
from . import logging
from .exception import PrimaryElected, PrimaryFailure
from .handler import EventHandler
from .protocol import Packets
from .connection import ClientConnection, MTClientConnection


class BootstrapManager(EventHandler):
    """
    Manage the bootstrap stage, lookup for the primary master then connect to it
    """

    Connection = ClientConnection
    _ask = Connection.ask
    if six.PY2:
        _ask = _ask.__func__
    _ask = staticmethod(_ask)

    def __init__(self, app, node_type, server=None, **extra):
        """
        Manage the bootstrap stage of a non-master node, it lookup for the
        primary master node, connect to it then returns when the master node
        is ready.
        """
        decodeAddress(server)
        self.server = server
        self.extra = extra
        self.node_type = node_type
        app.nm.reset()

    uuid = property(lambda self: self.app.uuid)

    def connectionCompleted(self, conn):
        EventHandler.connectionCompleted(self, conn)
        self._ask(conn, Packets.RequestIdentification(self.node_type,
            self.uuid, self.server, self.app.name, None, self.extra))

    def connectionFailed(self, conn):
        EventHandler.connectionFailed(self, conn)
        self.current = None

    def connectionLost(self, conn, new_state):
        self.current = None

    def _acceptIdentification(self, node):
        assert self.current is node, (self.current, node)

    def getPrimaryConnection(self):
        """
        Primary lookup/connection process.
        Returns when the connection is made.
        """
        logging.info('connecting to a primary master node')
        app = self.app
        poll = app.em.poll
        index = 0
        self.current = None
        # retry until identified to the primary
        while True:
            try:
                while self.current:
                    if self.current.isIdentified():
                        return self.current, self.current.getConnection()
                    # This normally processes at most one packet. This is
                    # important if this packet is AcceptIdentification:
                    # then we return and the caller changes the handler
                    # before processing the next packet.
                    # However, if the connection is lost we may try to process
                    # all pending packets (Connection._closure), leading
                    # to harmless 'unexpected packet' errors in logs.
                    try:
                        poll(1)
                    except PrimaryFailure:
                        # ThreadedApplication._getMasterConnection may cause
                        # this exception from other threads: not only it's
                        # useless to break this poll loop, but aborting this
                        # method this way would also leave self.current in a
                        # wrong state (retrying to connect to this node would
                        # cause an assertion failure in Node.setConnection).
                        assert isinstance(self, MTBootstrapManager), self
            except PrimaryElected as e:
                if self.current:
                    self.current.getConnection().close()
                self.current, = e.args
                index = app.nm.getMasterList().index(self.current)
            else:
                # select a master
                master_list = app.nm.getMasterList()
                index = (index + 1) % len(master_list)
                self.current = master_list[index]
            self.Connection(app, self, self.current)
            # Note that the connection may be already closed. This happens when
            # the kernel reacts so quickly to a closed port that 'connect'
            # fails on the first call. In such case, poll(1) would deadlock
            # if there's no other connection to timeout.


class MTBootstrapManager(BootstrapManager):

    def __init__(self, *args, **kw):
        dispatcher = kw.pop('dispatcher')
        self.Connection = lambda *args, **kw: MTClientConnection(
            dispatcher=dispatcher, *args, **kw)
        super(MTBootstrapManager, self).__init__(*args, **kw)
