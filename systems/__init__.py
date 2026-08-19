"""Registry of systems under test.

Plug-and-play: adding a system = one adapter module in this package plus one
registry entry here. The runner knows only this dict and the base System
contract. Keys are the dataset identifiers in results/runs.jsonl — frozen.
"""
from .mqcrdt import MqttCrdtSystem
from .mqtt import MqttSystem
from .proto import CrdtSystem
from .shadow import ShadowSystem
from .yjs import YjsSystem

SYSTEMS = {
    "crdt": lambda: YjsSystem(),
    "crdtproto": lambda: CrdtSystem(),
    "shadow": lambda: ShadowSystem(),
    "mqtt0": lambda: MqttSystem(0),
    "mqtt1": lambda: MqttSystem(1),
    "mqtt1p": lambda: MqttSystem(1, persist=True),
    # hardened-broker rebuttal variant: unbounded queue + batched jittered client
    "mqtt1u": lambda: MqttSystem(1, unbounded=True, batch=True),
    # CRDT-over-MQTT hybrids (transport-held-constant control condition)
    "mqcrdta": lambda: MqttCrdtSystem(0),
    "mqcrdte": lambda: MqttCrdtSystem(10.0),
    # instrumented twin of mqcrdte: same code path plus a repair trace and
    # broker logs. Diagnostic only — never a dataset row.
    "mqcrdtet": lambda: MqttCrdtSystem(10.0, trace=True),
    # same, with the broker packet ceiling raised to MQTT's protocol maximum
    # (268435455 B): isolates "repair is too big for the broker" from
    # "repair is broken" — diagnostic only.
    "mqcrdtep": lambda: MqttCrdtSystem(10.0, trace=True, max_packet=268435455),
}
