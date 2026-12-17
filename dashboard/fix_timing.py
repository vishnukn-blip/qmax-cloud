with open("app.py", "r") as f:
    app = f.read()

# Fix 1: call refreshThresholds inside loadDevices after device is set
OLD = '''    if (j.data.length) currentDevice = j.data[0].device_id;
  } catch(e) {}
}'''

NEW = '''    if (j.data.length) {
      currentDevice = j.data[0].device_id;
      refreshThresholds();
    }
  } catch(e) {}
}'''

if OLD in app:
    app = app.replace(OLD, NEW)
    print("✅ Fix 1 done: refreshThresholds called after device loaded")
else:
    print("❌ Fix 1 FAILED")

# Fix 2: also refresh thresholds when user switches device
OLD2 = '''function setDevice(id) {
  currentDevice = id;
  refreshLatest();
  refreshHistory();
  refreshAcks();
}'''

NEW2 = '''function setDevice(id) {
  currentDevice = id;
  refreshLatest();
  refreshHistory();
  refreshAcks();
  refreshThresholds();
}'''

if OLD2 in app:
    app = app.replace(OLD2, NEW2)
    print("✅ Fix 2 done: refreshThresholds on device switch")
else:
    print("❌ Fix 2 FAILED")

with open("app.py", "w") as f:
    f.write(app)
print("\n🎉 Done!")
