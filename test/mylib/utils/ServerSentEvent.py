from flask import Flask, Response, request, abort
import json, threading, queue, time
from functools import lru_cache


MAX_SSE_CONN = 5
subscribers = []
subs_lock   = threading.Lock()

def event_producer():
    """示範：每 5 秒產生一筆測試事件"""
    i = 0
    while True:
        time.sleep(5)
        evt = {
            "EventType": "TestEvent",
            "EventId":  f"EVT{i}",
            "Message":  f"Message {i}",
            "EventTimestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        with subs_lock:
            for q in subscribers:
                q.put(evt)
        i += 1

def start_SSE_threading():
    # 背景執行事件產生
    threading.Thread(target=event_producer, daemon=True, name="SSE_threads").start()

def event_stream(filters=None):
    # 初始化 佇列
    q = queue.Queue()
    with subs_lock:
        if len(subscribers) >= MAX_SSE_CONN:
            abort(503, "Too many SSE connections")
        subscribers.append(q)
    
    try:
        while True:
            evt = q.get()
            
            if evt is None:
                break
            
            yield f"event: {evt['EventType']}\n"
            yield "data: " + json.dumps(evt) + "\n\n"
    except GeneratorExit:
        pass
    finally:
        with subs_lock:
            if q in subscribers:
                subscribers.remove(q)
            

def clear_subscribers():
    """在 ServiceEnabled 轉 false→true 時呼叫，用來清掉連線和 backlog"""
    # 1. 清掉所有訂閱者的 queue（順便觸發 SSE 端的 GeneratorExit）
    with subs_lock:
        for q in subscribers:
            # 如果想主動通知 client 斷線，可往 q 裡放特殊訊號
            q.put(None)
        subscribers.clear()      
        


