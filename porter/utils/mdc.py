from contextvars import ContextVar

_mdc_store = ContextVar("mdc_store", default={})

def put(key: str, value: str):
    store = dict(_mdc_store.get())
    store[key] = value
    _mdc_store.set(store)

def remove(key: str):
    store = dict(_mdc_store.get())
    store.pop(key, None)
    _mdc_store.set(store)
