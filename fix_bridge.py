content = open('/app/bridge.py').read()

old = '''       clean = clean.replace("\\r", "").replace("\\n", " ")
       d = json.loads(clean)'''

new = '''       clean = clean.replace("\\r", "").replace("\\n", " ")
       import re
       topic_device_id = msg.topic.split("/")[0]
       clean = re.sub(r\'"DeviceID"\\s*:\\s*"[^"]*"\', \'"DeviceID": "\' + topic_device_id + \'"\', clean)
       d = json.loads(clean)'''

if old in content:
    content = content.replace(old, new)
    open('/app/bridge.py', 'w').write(content)
    print("SUCCESS - patch applied")
else:
    print("ERROR - pattern not found")
    print("Looking for pattern around line 167...")
