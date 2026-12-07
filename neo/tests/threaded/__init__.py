#
# Copyright (C) 2011-2019  Nexedi SA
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

# XXX: Consider using ClusterStates.STOPPING to stop clusters

import hashlib, os, random, select, socket, sys, tempfile
import six.moves._thread as _thread, threading, time, traceback, weakref
from collections import deque
from contextlib import contextmanager
try:
    from email import message_from_bytes
except ImportError:
    from email import message_from_string as message_from_bytes
from itertools import count
from functools import partial, wraps
from operator import call
from six.moves.cPickle import dumps
from six.moves.urllib.parse import urlencode, urlunsplit
from zlib import decompress
import transaction, ZODB
from neo import *
import neo.admin.app, neo.master.app, neo.storage.app
import neo.client.app, neo.neoctl.app
from neo.admin.handler import MasterEventHandler
from neo.client import Storage
from neo.client.exception import NEOPrimaryMasterLost
from neo.lib import logging
from neo.lib.connection import BaseConnection, \
    ClientConnection, Connection, ConnectionClosed, ListeningConnection
from neo.lib.connector import SocketConnector, ConnectorException
from neo.lib.handler import EventHandler
from neo.lib.locking import Event, SimpleQueue, Empty
from neo.lib.protocol import ZERO_OID, ZERO_TID, MAX_TID, uuid_str, \
    ClusterStates, Enum, NodeStates, NodeTypes, Packets, formatAddress
from neo.lib.util import cached_property, parseMasterList, p64
from neo.master.recovery import  RecoveryManager
from neo.storage.database.importer import ImporterDatabaseManager
from .. import (getTempDirectory, setupMySQL, reserveEphemeralPort,
    ImporterConfigParser, NeoTestBase, Patch,
    ADDRESS_TYPE, IP_VERSION_FORMAT_DICT, DB_PREFIX)

BIND = IP_VERSION_FORMAT_DICT[ADDRESS_TYPE], 0
LOCAL_IP = socket.inet_pton(ADDRESS_TYPE, IP_VERSION_FORMAT_DICT[ADDRESS_TYPE])
TIC_LOOP = range(1000)


class LockLock(object):
    """Double lock used as synchronisation point between 2 threads

    Used to wait that a slave thread has reached a specific location, and to
    keep it suspended there. It resumes on __exit__
    """

    def __init__(self):
        self._l = threading.Lock(), threading.Lock()

    def __call__(self):
        """Define synchronisation point for both threads"""
        if self._owner == _thread.get_ident():
            self._l[0].acquire()
        else:
            self._l[0].release()
            self._l[1].acquire()

    def __enter__(self):
        self._owner = _thread.get_ident()
        for l in self._l:
            l.acquire(0)
        return self

    def __exit__(self, t, v, tb):
        try:
            self._l[1].release()
        except _thread.error:
            pass


class FairLock(deque):
    """Same as a threading.Lock except that waiting threads are queued, so that
    the first one waiting for the lock is the first to get it. This is useful
    when several concurrent threads fight for the same resource in loop:
    the owner could give too little time for other to get a chance to acquire,
    blocking them for a long time with bad luck.
    """

    def __enter__(self, _allocate_lock=threading.Lock):
        me = _allocate_lock()
        me.acquire()
        self.append(me)
        other = self[0]
        while me is not other:
            with other:
                other = self[0]

    def __exit__(self, t, v, tb):
        self.popleft().release()


class Serialized(object):
    """
    "Threaded" tests run all nodes in the same process as the test itself,
    and threads are scheduled by this class, which mainly provides 2 features:
    - more determinism, by minimizing the number of active threads, and
      switching them in a round-robin;
    - tic() method to wait only the necessary time for the cluster to be idle.

    The basic concept is that each thread has a lock that always gets acquired
    by itself. The following pattern is used to yield the processor to the next
    thread:
        release(); acquire()
    It should be noted that this is not atomic, i.e. all other threads
    sometimes complete before a thread tries to acquire its lock: in order that
    the previous thread does not fail by releasing an un-acquired lock,
    we actually use Semaphores instead of Locks.

    The epoll object of each node is hooked so that thread switching happens
    before polling for network activity. An extra epoll object is used to
    detect which node has a readable epoll object.
    """
    check_timeout = False
    _disabled = False

    @classmethod
    def init(cls):
        if cls._disabled:
            return
        cls._busy = set()
        cls._busy_cond = threading.Condition(threading.Lock())
        cls._epoll = select.epoll()
        cls._pdb = None
        cls._sched_lock = threading.Semaphore(0)
        cls._tic_lock = FairLock()
        cls._fd_dict = {}

    @classmethod
    def idle(cls, owner):
        with cls._busy_cond:
            cls._busy.discard(owner)
            cls._busy_cond.notify_all()

    @classmethod
    def stop(cls):
        if cls._disabled:
            return
        assert not cls._fd_dict, ("file descriptor leak (%r)\nThis may happen"
            " when a test fails, in which case you can see the real exception"
            " by disabling this one." % cls._fd_dict)
        del(cls._busy, cls._busy_cond, cls._epoll, cls._fd_dict,
            cls._pdb, cls._sched_lock, cls._tic_lock)

    @classmethod
    def _sort_key(cls, fd_event):
        return -cls._fd_dict[fd_event[0]]._last

    @classmethod
    @contextmanager
    def until(cls, patched, **patch):
        if cls._disabled:
            l = threading.Lock()
            l.acquire()
            (name, patch), = six.iteritems(patch)
            def release():
                p.revert()
                l.release()
            with Patch(patched, **{name: partial(patch, release)}) as p:
                yield l.acquire
        else:
            yield cls.tic

    @classmethod
    @contextmanager
    def pdb(cls):
        try:
            cls._pdb = sys._getframe(2).f_trace.__self__
            cls._pdb.set_continue()
        except AttributeError:
            cls._pdb = None # for pure-Python implementation of coverage
        yield
        p = cls._pdb
        if p is not None:
            cls._pdb = None
            t = threading.currentThread()
            p.stdout.write(getattr(t, 'node_name', t.name))
            p.set_trace(sys._getframe(3))

    @classmethod
    def log(cls, depth=1):
        x = sys._getframe(depth)
        x = x.f_code.co_filename, x.f_lineno
        logging.info('tic (%s:%u) ...', *x)

    @classmethod
    def loop(cls, stop):
        # XXX: redundant with tic(stop) ?
        assert not cls._disabled
        for i in TIC_LOOP:
            r = stop()
            if r:
                return r
            cls.tic(step=1, quiet=True, timeout=.001)
        ConnectionFilter.log()
        raise Exception("tic is looping forever")

    @classmethod
    def tic(cls, step=-1, check_timeout=(), quiet=False, stop=None,
            # BUG: We overuse epoll as a way to know if there are pending
            #      network messages. Sometimes, and this is more visible with
            #      a single-core CPU, other threads are still busy and haven't
            #      sent anything yet on the network. This causes tic() to
            #      return prematurely. Passing a non-zero value is a hack.
            #      We also increase SocketConnector.SOMAXCONN in tests so that
            #      a connection attempt is never delayed inside the kernel.
            timeout=0):
        if stop is not None: # XXX: see loop() method
            stop_timeout = time.time() + 5
        if cls._disabled:
            assert step == -1 and not (check_timeout or stop is None)
            quiet or cls.log(2)
            while True:
                timeout += .001
                time.sleep(timeout)
                if stop():
                    return
                if stop_timeout < time.time():
                    return True
        # If you're in a pdb here, 'n' switches to another thread
        # (the following lines are not supposed to be debugged into)
        with cls._tic_lock, cls.pdb():
            quiet or cls.log(2)
            if cls._busy:
                with cls._busy_cond:
                    while cls._busy:
                        cls._busy_cond.wait()
            for app in check_timeout:
                app.em.epoll.check_timeout = True
                app.em.wakeup()
                del app
            while step:
                event_list = cls._epoll.poll(timeout)
                if event_list:
                    step -= 1
                    event_list.sort(key=cls._sort_key)
                    next_lock = cls._sched_lock
                    for fd, event in event_list:
                        self = cls._fd_dict[fd]
                        self._release_next = next_lock.release
                        next_lock = self._lock
                    del self
                    next_lock.release()
                    cls._sched_lock.acquire()
                    # A node that keeps sending packets (e.g. a client that
                    # reconnects in loop to a master that is not ready)
                    # would otherwise prevent tic() from returning.
                    if stop is not None and stop_timeout < time.time():
                        return True
                elif stop is None or stop():
                    break
                elif stop_timeout < time.time():
                    return True
                else:
                    timeout += .001

    def __init__(self, app, busy=True):
        if self._disabled:
            return
        self._epoll = app.em.epoll
        app.em.epoll = self
        # XXX: It may have been initialized before the SimpleQueue is patched.
        thread_container = getattr(app, '_thread_container', None)
        thread_container is None or thread_container.__init__()
        if busy:
            self._busy.add(self) # block tic until app waits for polling

    def __getattr__(self, attr):
        if attr in ('close', 'modify', 'register', 'unregister'):
            return getattr(self._epoll, attr)
        return self.__getattribute__(attr)

    def poll(self, timeout):
        if self.check_timeout:
            assert timeout >= 0, (self, timeout)
            del self.check_timeout
        elif timeout:
            with self.pdb(): # same as in tic()
                release = self._release_next
                self._release_next = None
                release()
                self._lock.acquire()
                self._last = time.time()
        return self._epoll.poll(timeout)

    def _release_next(self):
        self._last = time.time()
        self._lock = threading.Semaphore(0)
        fd = self._epoll.fileno()
        cls = self.__class__
        cls._fd_dict[fd] = self
        cls._epoll.register(fd)
        cls.idle(self)

    def exit(self):
        fd = self._epoll.fileno()
        cls = self.__class__
        if cls._fd_dict.pop(fd, None) is None:
            cls.idle(self)
        else:
            cls._epoll.unregister(fd)
            self._release_next()

class TestSerialized(Serialized):

    def __init__(*args):
        Serialized.__init__(busy=False, *args)

    def poll(self, timeout):
        if timeout:
            Serialized.loop(partial(self._epoll.poll, 0))
        return self._epoll.poll(timeout)


class PatchedRLock(object):

    def __init__(self, lock):
        self.__lock = lock
        self.__owner = _thread.get_ident()

    @property
    def __enter__(self):
        assert self.__owner != _thread.get_ident()
        return self.__lock.__enter__

    @property
    def __exit__(self):
        return self.__lock.__exit__

    def _is_owned(self):
        return self.__owner == _thread.get_ident() or self.__lock._is_owned()


class FakeSMTP(list):

    close = connect = lambda *_: None

    def sendmail(self, *args):
        self.append(args)


class Node(object):

    def getConnectionList(self, *peers):
        def addr(c):
            # Do not identify only by source address because 2 TCP connections
            # can have same source host:port to different destinations.
            if c:
                a = c.addr
                b = c.getAddress()
                return (b, a) if c.is_server else (ServerNode.resolv(a), b)
        addr_set = {addr(c.connector) for peer in peers
            for c in six.itervalues(peer.em.connection_dict)
            if isinstance(c, Connection)}
        addr_set.discard(None)
        return (c for c in six.itervalues(self.em.connection_dict)
            if isinstance(c, Connection) and addr(c.connector) in addr_set)

    def filterConnection(self, *peers):
        return ConnectionFilter(self.getConnectionList(*peers))

    @contextmanager
    def patchDeferred(self, method):
        deferred = []
        with Patch(method.__self__, **{method.__name__:
                lambda orig, *args, **kw: deferred.append(
                      partial(orig, *args, **kw))}) as p:
            yield p
        self.em.wakeup(*deferred)

class ServerNodeType(type):

    def __init__(cls, name, bases, d):
        if Node not in bases and threading.Thread not in cls.__mro__:
            cls.__bases__ = bases + (threading.Thread,)
            cls.node_type = getattr(NodeTypes, name[:-11].upper())
            cls._node_list = []
            host = socket.inet_ntop(ADDRESS_TYPE,
                LOCAL_IP[:-1] + six.int2byte(2 + len(cls._server_class_dict)))
            cls._virtual_ip = str2bytes(host)
            cls._server_class_dict[host] = cls

class ServerNode(six.with_metaclass(ServerNodeType, Node)):

    _server_class_dict = {}

    @staticmethod
    def resetPorts():
        for cls in six.itervalues(ServerNode._server_class_dict):
            del cls._node_list[:]

    @classmethod
    def newAddress(cls):
        address = cls._virtual_ip, len(cls._node_list)
        cls._node_list.append(None)
        return address

    @classmethod
    def resolv(cls, address):
        try:
            cls = cls._server_class_dict[address[0]]
        except KeyError:
            return address
        return decodeAddress(cls._node_list[address[1]].getListeningAddress())

    def __init__(self, cluster=None, address=None, **kw):
        if not address:
            address = self.newAddress()
        if cluster is None:
            master_nodes = ()
            name = kw.get('name', 'test')
        else:
            master_nodes = cluster.master_nodes
            name = kw.get('name', cluster.name)
        port = address[1]
        if address is BIND:
            address = encodeAddress(BIND)
        else:
            self._node_list[port] = weakref.proxy(self)
        self._init_args = init_args = kw.copy()
        init_args['cluster'] = cluster
        init_args['address'] = address
        threading.Thread.__init__(self)
        self.daemon = True
        self.node_name = '%s_%u' % (self.node_type, port)
        if cluster:
            ssl = kw['ssl_credentials']
            if ssl:
                self.ssl_reload = '\0neo.tests[%s]:%s/%s' % (
                    os.getpid(), cluster.name, self.node_name)
                # PY3: ... = *ssl, ...
                kw['ssl_credentials'] = ssl + (self.ssl_reload,)
        kw.update(cluster=name, bind=address,
            masters=master_nodes and parseMasterList(master_nodes))
        super(ServerNode, self).__init__(kw)

    def getVirtualAddress(self):
        return self._init_args['address']

    def resetNode(self, **kw):
        assert not self.is_alive()
        init_args = self._init_args
        init_args['reset'] = False
        if __debug__:
            x = set(kw).difference(init_args)
            assert not x or x.issubset(self.option_parser.getOptionDict()), (
                kw, init_args)
        init_args.update(kw)
        self.close()
        self.__init__(**init_args)

    if six.PY3:
        def close(self):
            assert not self.is_alive(), self
            super().close()
            from threading import _dangling
            _dangling.remove(self) # otherwise, threading._after_fork complains

    def start(self):
        Serialized(self)
        threading.Thread.start(self)

    def run(self):
        try:
            super(ServerNode, self).run()
        finally:
            self._afterRun()
            logging.debug('stopping %r', self)
            if isinstance(self.em.epoll, Serialized):
                self.em.epoll.exit()

    def _afterRun(self):
        try:
            self.listening_conn.close()
            self.listening_conn = None
        except AttributeError:
            pass

    def getListeningAddress(self):
        try:
            return self.listening_conn.getAddress()
        except AttributeError:
            raise ConnectorException

    def stop(self):
        self.em.wakeup(_thread.exit)

class AdminApplication(ServerNode, neo.admin.app.Application):

    def SMTP(self):
        return self.smtp

    @cached_property
    def smtp(self):
        return FakeSMTP()

class MasterApplication(ServerNode, neo.master.app.Application):
    pass

class StorageApplication(ServerNode, neo.storage.app.Application):

    dm = type('', (), {'close': lambda self: None, 'lock': threading.RLock()})()

    def _afterRun(self):
        super(StorageApplication, self)._afterRun()
        try:
            self.dm.close()
            del self.dm
        except (AssertionError, # XXX: deferred commit without lock
                                #      (e.g. test2Clusters)
                AttributeError):
            pass
        if self.master_conn:
            self.master_conn.close()

    def close(self):
        with self.dm.lock:
            super(StorageApplication, self).close()

    def loadConfiguration(self):
        with Patch(logging, name=self.node_name):
            super(StorageApplication, self).loadConfiguration()

    def getAdapter(self):
        return self._init_args['adapter']

    @contextmanager
    def ignoreDmLock(self, only_importer=False):
        dm = self.dm
        if isinstance(dm, ImporterDatabaseManager):
            _dm = dm.db
        elif only_importer:
            with dm.lock:
                yield dm
            return
        else:
            _dm = dm
        with Patch(_dm, lock=PatchedRLock(_dm.lock)):
            yield dm

    def getDataLockInfo(self):
        dm = self.dm
        with dm.lock:
            index = tuple(dm.query_str(
                "SELECT id, hash, compression FROM data"))
            assert set(dm._uncommitted_data).issubset(x[0] for x in index)
            get = dm._uncommitted_data.get
            return {(bytes(h), # PY3: unbuffer
                     c & 0x7f): get(i, 0) for i, h, c in index}

    def sqlCount(self, table):
        with self.dm.lock:
            (r,), = self.dm.query_str("SELECT COUNT(*) FROM " + table)
        return r

    def checksumPartition(self, partition, max_tid=MAX_TID):
        dm = self.dm
        args = ZERO_TID, max_tid, None, partition
        trans = hashlib.md5()
        with dm.lock:
            for tid in dm.getReplicationTIDList(*args):
                trans.update(dumps(dm.getTransaction(tid)))
            obj = hashlib.md5()
            for tid, oid in dm.getReplicationObjectList(*args,
                                                        min_oid=ZERO_OID):
                obj.update(dumps(dm.fetchObject(oid, tid)))
        return trans.hexdigest(), obj.hexdigest()

class ClientApplication(Node, neo.client.app.Application):

    def _run(self):
        try:
            Serialized(self)
            super(ClientApplication, self)._run()
        finally:
            if isinstance(self.em.epoll, Serialized):
                self.em.epoll.exit()

    def getConnectionList(self, *peers):
        for peer in peers:
            if isinstance(peer, MasterApplication):
                conn = self._getMasterConnection()
            else:
                assert isinstance(peer, StorageApplication)
                conn = self.getStorageConnection(self.nm.getByUUID(peer.uuid))
            yield conn

    def extraCellSortKey(self, key):
        return Patch(self, getCellSortKey=lambda orig, cell:
            (orig(cell, lambda: key(cell)), random.random()))

    def closeAllStorageConnections(self):
        for node in self.nm.getStorageList():
            conn = node._connection # XXX
            if conn is not None:
                conn.setReconnectionNoDelay()
                conn.close()

    def closeMasterConnection(self, wait=False):
        conn = self.master_conn
        self.em.wakeup(conn.close)
        if wait:
            Serialized.loop(conn.isClosed)

    def registeredInDispatcher(self, conn):
        """Check if a connection is registered into message table."""
        return bool(self.dispatcher.message_table.get(id(conn)))


class NeoCTL(neo.neoctl.app.NeoCTL):

    def __init__(self, *args, **kw):
        super(NeoCTL, self).__init__(*args, **kw)
        TestSerialized(self)


class LoggerThreadName(str):

    def __new__(cls, default='TEST'):
        return str.__new__(cls, default)

    def __getattribute__(self, attr):
        return getattr(str(self), attr)

    def __hash__(self):
        return id(self)

    def __str__(self):
        t = threading.currentThread()
        if t.name == 'BackgroundWorker':
            t, = t._args if six.PY3 else t._Thread__args
            return t().node_name
        try:
            return t.node_name
        except AttributeError:
            return str.__str__(self)


class ConnectionFilter(object):

    filtered_count = 0
    filter_list = []
    filter_queue = weakref.WeakKeyDictionary() # XXX: see the end of __new__
    lock = threading.RLock()
    _addPacket = Connection._addPacket

    @contextmanager
    def __new__(cls, conn_list=()):
        self = object.__new__(cls)
        self.filter_dict = {}
        self.conn_list = frozenset(conn_list)
        if not cls.filter_list:
            def _addPacket(conn, packet):
                with cls.lock:
                    try:
                        queue = cls.filter_queue[conn]
                    except KeyError:
                        for self in cls.filter_list:
                            if self._test(conn, packet):
                                self.filtered_count += 1
                                break
                        else:
                            return cls._addPacket(conn, packet)
                        cls.filter_queue[conn] = queue = deque()
                    p = packet.__class__
                    logging.debug("queued %s#0x%04x for %s",
                                  p.__name__, packet.getId(), conn)
                    p = packet.__new__(p)
                    p.__dict__.update(packet.__dict__)
                    queue.append(p)
            Connection._addPacket = _addPacket
        try:
            cls.filter_list.append(self)
            yield self
        finally:
            del cls.filter_list[-1:]
            if not cls.filter_list:
                Connection._addPacket = cls._addPacket if six.PY3 else \
                                        cls._addPacket.__func__
            # Retry even in case of exception, at least to avoid leaks in
            # filter_queue. Sometimes, WeakKeyDictionary only does the job
            # only an explicit call to gc.collect.
            with cls.lock:
                cls._retry()

    def _test(self, conn, packet):
        if not self.conn_list or conn in self.conn_list:
            for filter in self.filter_dict:
                if filter(conn, packet):
                    return True
        return False

    @classmethod
    def retry(cls):
        with cls.lock:
            cls._retry()

    @classmethod
    def _retry(cls):
        for conn, queue in list(cls.filter_queue.items()):
            while queue:
                packet = queue.popleft()
                for self in cls.filter_list:
                    if self._test(conn, packet):
                        queue.appendleft(packet)
                        break
                else:
                    if conn.isClosed():
                        queue.clear()
                    else:
                        # Use the thread that created the packet to reinject it,
                        # to avoid a race condition on Connector.queued.
                        conn.em.wakeup(lambda conn=conn, packet=packet:
                            conn.isClosed() or cls._addPacket(conn, packet))
                    continue
                break
            else:
                del cls.filter_queue[conn]

    @classmethod
    def log(cls):
        try:
            if cls.filter_queue:
                logging.info('%s:', cls.__name__)
                for conn, queue in six.iteritems(cls.filter_queue):
                    app = NEOThreadedTest.getConnectionApp(conn)
                    logging.info('  %s %s:', uuid_str(app.uuid), conn)
                    for p in queue:
                        logging.info('    #0x%04x %s',
                                     p.getId(), p.__class__.__name__)
        except Exception:
            logging.exception('')

    def add(self, filter, *patches):
        with self.lock:
            self.filter_dict[filter] = patches
            for p in patches:
                p.apply()

    def remove(self, *filters):
        with self.lock:
            for filter in filters:
                for p in self.filter_dict.pop(filter):
                    p.revert()
            self._retry()

    def discard(self, *filters):
        try:
            self.remove(*filters)
        except KeyError:
            pass

    def __contains__(self, filter):
        return filter in self.filter_dict

    def byPacket(self, packet_type, *args):
        patches = []
        other = []
        for x in args:
            (patches if isinstance(x, Patch) else other).append(x)
        def delay(conn, packet):
            return isinstance(packet, packet_type) and False not in (
                callback(conn) for callback in other)
        self.add(delay, *patches)
        return delay

    def __getattr__(self, attr):
        if attr.startswith('delay'):
            return partial(self.byPacket, getattr(Packets, attr[5:]))
        return self.__getattribute__(attr)

class NEOCluster(object):

    SSL = None

    def ClientApplication__init__(orig, self, master_nodes, name, **kw):
        # This is a monkey-patch for reflink, which does not use above subclass.
        orig(self, master_nodes, name, **kw)
        connected = self.connected
        def wait():
            if Serialized._disabled:
                return type(connected).wait(connected)
            logging.info('<ClientApplication>.connected.wait()')
            Serialized.loop(lambda: connected._flag)
        connected.wait = wait
        self.poll_thread.node_name = name
        # Smaller cache to speed up tests that checks behaviour when it's too
        # small. See also NEOCluster.cache_size
        self._cache.max_size //= 1024

    def SimpleQueue__init__(orig, self):
        orig(self)
        if Serialized._disabled:
            return
        lock = self._lock
        def _lock(blocking=True):
            if blocking:
                logging.info('<SimpleQueue>._lock.acquire()')
                Serialized.loop(partial(lock, False))
            return lock(False)
        self._lock = _lock
    if hasattr(SimpleQueue, 'get_nowait'):
        def SimpleQueue__init__(orig, self):
            orig(self)
            if Serialized._disabled:
                return
            _get = self.get
            def get(blocking=True):
                try:
                    return _get(False)
                except Empty:
                    if not blocking:
                        raise
                logging.info('<SimpleQueue>.get()')
                @Serialized.loop
                def _():
                    try:
                        return _get(False)
                    except Empty:
                        pass
            self.get = get
    _patches = (
        Patch(BaseConnection, getTimeout=lambda orig, self: None),
        Patch(neo.client.app.Application, __init__=ClientApplication__init__),
        Patch(SimpleQueue, __init__=SimpleQueue__init__),
        Patch(SocketConnector, CONNECT_LIMIT=0),
        Patch(SocketConnector, SOMAXCONN=128), # see Serialized.tic comment
        Patch(SocketConnector, _bind=lambda orig, self, addr: orig(self, BIND)),
        Patch(SocketConnector, _connect = lambda orig, self, addr:
            orig(self, ServerNode.resolv(addr))))
    _patch_count = 0
    _resource_dict = weakref.WeakValueDictionary()

    def _allocate(self, resource, new):
        result = resource, new()
        while result in self._resource_dict:
            result = resource, new()
        self._resource_dict[result] = self
        return result[1]

    def _allocateName(self, _new=lambda: random.randint(0, 100)):
        return 'neo_%s' % self._allocate('name', _new)

    @staticmethod
    def _patch():
        cls = NEOCluster
        cls._patch_count += 1
        if cls._patch_count > 1:
            return
        for patch in cls._patches:
            patch.apply()
        Serialized.init()

    @staticmethod
    def _unpatch():
        cls = NEOCluster
        assert cls._patch_count > 0
        cls._patch_count -= 1
        if cls._patch_count:
            return
        for patch in cls._patches:
            patch.revert()
        Serialized.stop()

    started = False
    monitor_reflink = None

    def __init__(self, master_count=1, partitions=1, replicas=0, upstream=None,
                       adapter=os.getenv('NEO_TESTS_ADAPTER', 'SQLite'),
                       storage_count=None, db_list=None, clear_databases=True,
                       compress=True, backup_count=0, backup_initially=False,
                       importer=None, autostart=None, dedup=False, name=None,
                       immediate_reconnection=True, monitor_reflink=False):
        self.name = name or self._allocateName()
        self.backup_list = [self._allocateName() for x in range(backup_count)]
        self.compress = compress
        self.immediate_reconnection = immediate_reconnection
        self.num_partitions = partitions
        master_list = [MasterApplication.newAddress()
                       for _ in range(master_count)]
        self.master_nodes = ' '.join(map(formatAddress, master_list))
        kw = dict(replicas=replicas, adapter=adapter,
            partitions=partitions, reset=clear_databases, dedup=dedup)
        kw['cluster'] = weak_self = weakref.proxy(self)
        kw['ssl_credentials'] = self.SSL
        if upstream is not None:
            self.upstream = weakref.proxy(upstream)
            kw.update(upstream_cluster=upstream.name,
                upstream_masters=parseMasterList(upstream.master_nodes))
        self.master_list = [MasterApplication(autostart=autostart,
                                              backup=backup_initially,
                                              address=x, **kw)
                            for x in master_list]
        if db_list is None:
            if storage_count is None:
                storage_count = replicas + 1
            index = count().__next__ if six.PY3 else count().next
            db_list = ['%s%u' % (DB_PREFIX, self._allocate('db', index))
                       for _ in range(storage_count)]
        if adapter == 'MySQL':
            db = setupMySQL(db_list, clear_databases)
        elif adapter == 'SQLite':
            db = os.path.join(getTempDirectory(), '%s.sqlite').__mod__
        else:
            assert False, adapter
        if importer:
            cfg = ImporterConfigParser(adapter, **importer)
            cfg.set("neo", "database", db(*db_list))
            db = os.path.join(getTempDirectory(), '%s.conf').__mod__
            with open(db(*db_list), "w") as f:
                cfg.write(f)
            kw["adapter"] = "Importer"
        kw['wait'] = 0
        self.storage_list = [StorageApplication(database=db(x), **kw)
                             for x in db_list]
        kw['monitor_email'] = self.name,
        if backup_count:
            kw['monitor_backup'] = self.backup_list
        if monitor_reflink:
            ip = IP_VERSION_FORMAT_DICT[ADDRESS_TYPE]
            self.monitor_reflink = reserveEphemeralPort(ADDRESS_TYPE, ip)
            kw['reflink'] = ip, self.monitor_reflink
        self.admin_list = [AdminApplication(**kw)]

    def __repr__(self):
        return "<%s(%s) at 0x%x>" % (self.__class__.__name__,
                                     self.name, id(self))

    # A few shortcuts that work when there's only 1 master/storage/admin
    @property
    def master(self):
        master, = self.master_list
        return master
    @property
    def storage(self):
        storage, = self.storage_list
        return storage
    @property
    def admin(self):
        admin, = self.admin_list
        return admin
    ###

    # More handy shortcuts for tests
    @property
    def backup_tid(self):
        return self.neoctl.getRecovery()[1]

    @property
    def last_tid(self):
        return self.primary_master.getLastTransaction()

    @property
    def primary_master(self):
        master, = [master for master in self.master_list if master.primary]
        return master

    @property
    def cache_size(self):
        return self.client._cache.max_size
    ###

    def __enter__(self):
        self._patch()
        return self

    def __exit__(self, t, v, tb):
        try:
            self.stop(None)
        finally:
            self._unpatch()

    def zurl(self):
        q = [] if self.compress else [('compress', 'false')]
        if self.SSL:
            q += zip(('ca', 'cert', 'key'), self.SSL)
        return urlunsplit(('neo', '%s@%s' % (
            self.name,
            self.master_nodes.replace(' ', ','),
            ), '', urlencode(q), ''))

    def resetNeoCTL(self):
        self.neoctl = NeoCTL(self.admin.getVirtualAddress(),
                             ssl_credentials=self.SSL)

    def start(self, storage_list=None, master_list=None, recovering=False):
        self.started = True
        self._patch() # for ZODB tests (threaded tests needs them earlier)
        self.resetNeoCTL()
        if master_list is None:
            master_list = self.master_list
        if storage_list is None:
            storage_list = self.storage_list
        def sendPartitionTable(release, orig, handler, *args):
            orig(handler, *args)
            if self.name == handler.app.name:
                release()
        def dispatch(release, orig, handler, *args):
            orig(handler, *args)
            app = handler.app
            if self.name == app.name:
                node_list = app.nm.getStorageList(only_identified=True)
                if len(node_list) == len(storage_list) and not any(
                        node.getConnection().isPending() for node in node_list):
                    release()
        expected_state = (ClusterStates.RECOVERING,) if recovering else (
            ClusterStates.RUNNING, ClusterStates.BACKINGUP)
        def notifyClusterInformation(release, orig, handler, conn, state):
            orig(handler, conn, state)
            if state in expected_state and handler.app is self.admin_list[0]:
                release()
        with Serialized.until(MasterEventHandler,
                sendPartitionTable=sendPartitionTable) as tic1, \
             Serialized.until(RecoveryManager, dispatch=dispatch) as tic2:
            for node in master_list:
                node.start()
            for node in self.admin_list:
                node.start()
            tic1()
            for node in storage_list:
                node.start()
            tic2()
            if not recovering:
                with Serialized.until(MasterEventHandler,
                        notifyClusterInformation=notifyClusterInformation,
                        ) as tic3:
                    self.startCluster()
                    tic3()
        self.checkStarted(expected_state, storage_list)

    def checkStarted(self, expected_state, storage_list=None):
        if isinstance(expected_state, Enum.Item):
            expected_state = expected_state,
        state = self.neoctl.getClusterState()
        assert state in expected_state, state
        expected_state = (NodeStates.PENDING
            if state == ClusterStates.RECOVERING
            else NodeStates.RUNNING)
        for node, expected_state in six.iteritems(
                storage_list if isinstance(storage_list, dict) else
                dict.fromkeys(self.storage_list if storage_list is None else
                              storage_list, expected_state)
                ):
            state = self.getNodeState(node)
            assert state == expected_state, (repr(node), state, expected_state)

    def stop(self, clear_databases=False,
             __print_exc=traceback.print_exc, **kw):
        if self.started:
            del self.started
            logging.debug("stopping %s", self)
            client = self.__dict__.get("client")
            client is None or self.__dict__.pop("db", client).close()
            node_list = self.admin_list + self.storage_list + self.master_list
            for node in node_list:
                node.stop()
            try:
                node_list.append(client.poll_thread)
            except AttributeError: # client is None or thread is already stopped
                pass
            self.join(node_list)
            self.neoctl.close()
            del self.neoctl
            logging.debug("stopped %s", self)
            self._unpatch()
        if clear_databases is None:
            try:
                for node_type in 'admin', 'storage', 'master':
                    for node in getattr(self, node_type + '_list'):
                        node.close()
            except:
                __print_exc()
                raise
        else:
            for node_type in 'master', 'storage', 'admin':
                reset_kw = kw.copy()
                if node_type == 'storage':
                    reset_kw['reset'] = clear_databases
                for node in getattr(self, node_type + '_list'):
                    node.resetNode(**reset_kw)

    def _newClient(self, **kw):
        kw.setdefault('compress', self.compress)
        kw.setdefault('immediate_reconnection', self.immediate_reconnection)
        return ClientApplication(name=self.name, master_nodes=self.master_nodes,
                                 ssl_credentials=self.SSL, **kw)

    @contextmanager
    def newClient(self, with_db=False, **kw):
        x = self._newClient(**kw)
        try:
            t = x.poll_thread
            closed = []
            if with_db:
                x = ZODB.DB(storage=self.getZODBStorage(client=x))
            else:
                # XXX: Do nothing if finally if the caller already closed it.
                x.close = lambda: closed.append(x.__class__.close(x))
            yield x
        finally:
            closed or x.close()
            self.join((t,))

    @cached_property
    def client(self):
        client = self._newClient()
        # Make sure client won't be reused after it was closed.
        def close():
            client = self.client
            del self.client, client.close
            client.close()
        client.close = close
        return client

    @cached_property
    def db(self):
        return ZODB.DB(storage=self.getZODBStorage())

    def startCluster(self):
        try:
            self.neoctl.startCluster()
        except SystemExit:
            Serialized.tic()
            if self.neoctl.getClusterState() not in (
                      ClusterStates.BACKINGUP,
                      ClusterStates.RUNNING,
                      ClusterStates.VERIFYING,
                  ):
                raise

    def enableStorageList(self, storage_list):
        self.neoctl.enableStorageList([x.uuid for x in storage_list])
        Serialized.tic()
        for node in storage_list:
            state = self.getNodeState(node)
            assert state == NodeStates.RUNNING, state

    def join(self, thread_list):
        thread_list = list(thread_list) # nonlocal
        def stop():
            alive = [t for t in thread_list if t.is_alive()]
            thread_list[:] = alive
            return not alive
        # A common cause for an endless loop here is that the client
        # keep reconnecting to the master. This behaviour can be disabled
        # with immediate_reconnection=False.
        if Serialized.tic(stop=stop, timeout=.001):
             # Map with repr before that threads become unprintable.
             raise RuntimeError(list(map(repr, thread_list)))

    def getNodeState(self, node):
        uuid = node.uuid
        for node in self.neoctl.getNodeList(node.node_type):
            if node[2] == uuid:
                return node[3]

    def getOutdatedCells(self):
        # Ask the admin instead of the primary master to check that it is
        # notified of every change.
        return [(i, cell.getUUID())
            for i, row in enumerate(self.admin.pt.partition_list)
            for cell in row
            if not cell.isReadable()]

    def getZODBStorage(self, **kw):
        try:
            app = kw.pop('client')
            assert not kw, kw
        except KeyError:
            app = self._newClient(**kw) if kw else self.client
        return Storage.Storage(None, self.name, _app=app)

    def importZODB(self, dummy_zodb=None, random=random):
        if dummy_zodb is None:
            from ..stat_zodb import PROD1
            dummy_zodb = PROD1(random)
        as_storage = dummy_zodb.as_storage
        return lambda count: self.getZODBStorage().copyTransactionsFrom(
            as_storage(count))

    def populate(self, transaction_list, tid=lambda i: p64(i+1),
                                         oid=lambda i: p64(i+1)):
        storage = self.getZODBStorage()
        tid_dict = {}
        for i, oid_list in enumerate(transaction_list):
            txn = transaction.Transaction()
            storage.tpc_begin(txn, tid(i))
            for o in oid_list:
                storage.store(oid(o), tid_dict.get(o),
                              str2bytes(repr((i, o))), '', txn)
            storage.tpc_vote(txn)
            i = storage.tpc_finish(txn)
            for o in oid_list:
                tid_dict[o] = i

    def getTransaction(self, db=None):
        txn = transaction.TransactionManager()
        return txn, (self.db if db is None else db).open(txn)

    def emptyCache(self, conn):
        self.client._cache.clear()
        conn.cacheMinimize()

    def moduloTID(self, partition):
        """Force generation of TIDs that will be stored in given partition"""
        partition = p64(partition)
        master = self.primary_master
        return Patch(master.tm, _nextTID=lambda orig, *args:
            orig(*args) if args else orig(partition, master.pt.getPartitions()))

    def sortStorageList(self):
        """Sort storages so that storage_list[i] has partition i for all i"""
        pt = [{x.getUUID() for x in x}
            for x in self.primary_master.pt.partition_list]
        n = len(self.storage_list)
        r = []
        x = [iter(pt[0])]
        while 1:
            try:
                r.append(next(x[-1]))
            except StopIteration:
                del r[-1], x[-1]
            else:
                if len(r) == n:
                    break
                x.append(iter(pt[len(r)].difference(r)))
        x = {x.uuid: x for x in self.storage_list}
        self.storage_list[:] = (x[r] for r in r)
        return self.storage_list

    def ticAndJoinStorageTasks(self):
        while True:
            Serialized.tic()
            for s in self.storage_list:
                try:
                    join = s.dm._background_worker._thread.join
                    break
                except AttributeError:
                    pass
            else:
                break
            join()


class NEOThreadedTest(NeoTestBase):

    __run_count = {}

    def setupLog(self):
        test_id = self.id()
        i = self.__run_count.get(test_id, 0)
        self.__run_count[test_id] = 1 + i
        if i:
            test_id += '-%s' % i
        logging._nid_dict.clear()
        logging.setup(os.path.join(getTempDirectory(), test_id + '.log'))
        return LoggerThreadName()

    def _tearDown(self, success):
        super(NEOThreadedTest, self)._tearDown(success)
        ServerNode.resetPorts()
        if success and logging._max_size is not None:
            with logging as db:
                db.execute("UPDATE packet SET body=NULL")
                db.commit()
                db.execute("VACUUM")

    tic = Serialized.tic

    def waitUntil(self, func, expected):
        assert Serialized._disabled # is it meaningfull if enabled?
        nonlocal_ = [None]
        def stop():
            r = nonlocal_[0] = func()
            return r == expected
        self.assertFalse(self.tic(stop=stop), (nonlocal_[0], expected))

    @contextmanager
    def getLoopbackConnection(self):
        app = MasterApplication(address=BIND,
            ssl_credentials=NEOCluster.SSL, replicas=0, partitions=1)
        try:
            handler = EventHandler(app)
            app.listening_conn = ListeningConnection(app, handler, app.server)
            yield ClientConnection(app, handler, app.nm.createMaster(
                address=app.listening_conn.getAddress(), uuid=app.uuid))
        finally:
            app.close()

    def getUnpickler(self, conn):
        reader = conn._reader
        def unpickler(data, compression=False):
            if compression:
                data = decompress(data)
            obj = reader.getGhost(data)
            reader.setGhostState(obj, data)
            return obj
        return unpickler

    class newPausedThread(threading.Thread):

        def __init__(self, func, *args, **kw):
            threading.Thread.__init__(self)
            self.__target = partial(func, *args, **kw)
            self.daemon = True

        def run(self):
            try:
                self.__result = self.__target()
            except SystemExit:
                self.__result = None
            except:
                self.__exc_info = sys.exc_info()
                if self.__exc_info[0] is NEOThreadedTest.failureException:
                    traceback.print_exception(*self.__exc_info)
            finally:
                del self.__target

        def join(self, timeout=None):
            threading.Thread.join(self, timeout)
            if not self.is_alive():
                try:
                    return self.__result
                except AttributeError:
                    exc_info = self.__exc_info
                    del self.__exc_info
                    six.reraise(*exc_info)

    class newThread(newPausedThread):

        def __init__(self, *args, **kw):
            NEOThreadedTest.newPausedThread.__init__(self, *args, **kw)
            self.start()

    def commitWithStorageFailure(self, client, txn):
        with Patch(client, _getFinalTID=lambda *_: None):
            self.assertRaises(ConnectionClosed, txn.commit)

    def assertPartitionTable(self, cluster, expected, pt_node=None,
                                   sort_by_nid=False):
        if sort_by_nid:
            index = lambda x: x
        else:
            index = [x.uuid for x in cluster.storage_list].index
        super(NEOThreadedTest, self).assertPartitionTable(
            (pt_node or cluster.admin).pt, expected,
            lambda x: index(x.getUUID()))

    @staticmethod
    def noConnection(jar, storage):
        return Patch(jar.db().storage.app,
            getStorageConnection=lambda orig, node:
                None if node.getUUID() == storage.uuid else orig(node))

    @staticmethod
    def getConnectionApp(conn):
        return getattr(conn.getHandler(), 'app', None)

    @staticmethod
    def readCurrent(ob):
        ob._p_activate()
        ob._p_jar.readCurrent(ob)

    def assertNoMonitorInformation(self, cluster):
        self.assertFalse(cluster.admin.smtp)

    def assertMonitor(self, cluster, severity, summary, *backups):
        msg = message_from_bytes(cluster.admin.smtp.pop(0)[2])
        self.assertIn(('OK', 'WARNING', 'PROBLEM')[severity], msg['subject'])
        msg = msg.get_payload().splitlines()
        def assertStartsWith(a, b):
            self.assertTrue(a.startswith(b), (a, b))
        assertStartsWith(msg.pop(0), summary)
        expected = {k.name: v for k, v in backups}
        while msg:
            self.assertFalse(msg.pop(0))
            x = expected.pop(msg.pop(0))
            assertStartsWith(msg.pop(0), '    %s' % x)
        self.assertFalse(expected)

    def checkPartitionReplicated(self, source, destination, partition, **kw):
        self.assertEqual(source.checksumPartition(partition, **kw),
                         destination.checksumPartition(partition, **kw))

    def checkReplicas(self, cluster):
        pt = cluster.primary_master.pt
        storage_dict = {x.uuid: x for x in cluster.storage_list}
        for offset in range(pt.getPartitions()):
            checksum_list = [
                storage_dict[x.getUUID()].checksumPartition(offset)
                for x in pt.getCellList(offset)]
            self.assertLess(1, len(checksum_list))
            self.assertEqual(1, len(set(checksum_list)),
                             (offset, checksum_list))


class ThreadId(list):

    def __call__(self):
        try:
            return self.index(_thread.get_ident())
        except ValueError:
            i = len(self)
            self.append(_thread.get_ident())
            return i


@call
class RandomConflictDict(dict):
    # One must not depend on how Python iterates over dict keys, because this
    # is implementation-defined behaviour. This patch makes sure of that when
    # resolving conflicts.

    def __new__(cls):
        from neo.client.transactions import Transaction
        def __init__(orig, self, *args):
            orig(self, *args)
            assert self.conflict_dict == {}
            self.conflict_dict = dict.__new__(cls)
        return Patch(Transaction, __init__=__init__)

    def popitem(self):
        try:
            k = random.choice(list(self))
        except IndexError:
            raise KeyError
        return k, self.pop(k)


def predictable_random(seed=None):
    # Because we have 2 running threads when client works, we can't
    # patch neo.client.pool (and cluster should have 1 storage).
    from neo.master import backup_app
    from neo.master.handlers import administration
    from neo.storage import replicator
    def decorator(wrapped):
        def wrapper(*args, **kw):
            s = repr(time.time()) if seed is None else seed
            logging.info("using seed %r", s)
            r = random.Random(s)
            try:
                administration.random = backup_app.random = replicator.random \
                    = r
                return wrapped(*args, **kw)
            finally:
                administration.random = backup_app.random = replicator.random \
                    = random
        return wraps(wrapped)(wrapper)
    return decorator

def with_cluster(serialized=True, start_cluster=True, **cluster_kw):
    def decorator(wrapped):
        def wrapper(self, *args, **kw):
            try:
                Serialized._disabled = not serialized
                with NEOCluster(**cluster_kw) as cluster:
                    if start_cluster:
                        cluster.start()
                    return wrapped(self, cluster, *args, **kw)
            finally:
                Serialized._disabled = False
        return wraps(wrapped)(wrapper)
    return decorator
