#!/usr/bin/env python3
"""
Patch: motor button colors based on motor state
- Motor OFF → ON button green, OFF button red
- Motor ON  → ON button grey (disabled look), OFF button red
Run: python3 patch_motor_buttons.py
"""

import re, shutil, sys
from pathlib import Path

APP = Path(__file__).parent / "app.py"
if not APP.exists():
    sys.exit(f"ERROR: {APP} not found. Run this script from the dashboard/ folder.")

shutil.copy(APP, APP.with_suffix(".py.bak_motorbtn"))
src = APP.read_text()

# ── 1. Add grey button CSS after .btn-off block ───────────────────────────
OLD_CSS = """  .btn-off {
    background: var(--danger);
    color: #fff;
  }
  .btn-off:hover  { filter: brightness(1.15); transform: translateY(-1px); }
  .btn-off:active { transform: translateY(0); }"""

NEW_CSS = OLD_CSS + """

  .btn-on-grey {
    background: #2a3a4a;
    color: #4a6a8a;
    border: 1px solid #2a4a6a;
    cursor: not-allowed;
  }
  .btn-on-grey:hover  { filter: none; transform: none; }
  .btn-on-grey:active { transform: none; }"""

assert OLD_CSS in src, "CSS anchor not found – already patched or file changed?"
src = src.replace(OLD_CSS, NEW_CSS, 1)

# ── 2. Add IDs to motor buttons ───────────────────────────────────────────
OLD_BTNS = """        <button class="btn btn-on"  onclick="motorControl(1)">MOTOR ON</button>
        <button class="btn btn-off" onclick="motorControl(0)">MOTOR OFF</button>"""

NEW_BTNS = """        <button class="btn btn-on"  id="btn-motor-on"  onclick="motorControl(1)">MOTOR ON</button>
        <button class="btn btn-off" id="btn-motor-off" onclick="motorControl(0)">MOTOR OFF</button>"""

assert OLD_BTNS in src, "Button HTML anchor not found – already patched or file changed?"
src = src.replace(OLD_BTNS, NEW_BTNS, 1)

# ── 3. Inject updateMotorButtons() after the motorBadge block in refreshLatest ──
OLD_JS = """    const motorBadge = document.getElementById("motor-badge");
    if (d.motor_status === 1) {
      motorBadge.textContent = "ON";
      motorBadge.className = "motor-status-badge motor-on";
    } else {
      motorBadge.textContent = "OFF";
      motorBadge.className = "motor-status-badge motor-off";
    }"""

NEW_JS = """    const motorBadge = document.getElementById("motor-badge");
    if (d.motor_status === 1) {
      motorBadge.textContent = "ON";
      motorBadge.className = "motor-status-badge motor-on";
    } else {
      motorBadge.textContent = "OFF";
      motorBadge.className = "motor-status-badge motor-off";
    }
    updateMotorButtons(d.motor_status);"""

assert OLD_JS in src, "JS motorBadge anchor not found – already patched or file changed?"
src = src.replace(OLD_JS, NEW_JS, 1)

# ── 4. Add updateMotorButtons() function before motorControl() ────────────
OLD_FN = """function motorControl(state) {
  sendCmd(1, { Motor_Control: state });
}"""

NEW_FN = """function updateMotorButtons(motorStatus) {
  const btnOn  = document.getElementById("btn-motor-on");
  const btnOff = document.getElementById("btn-motor-off");
  if (!btnOn || !btnOff) return;
  if (motorStatus === 1) {
    // Motor is ON → ON button grey, OFF button red (active)
    btnOn.className  = "btn btn-on-grey";
    btnOff.className = "btn btn-off";
  } else {
    // Motor is OFF → ON button green (active), OFF button red
    btnOn.className  = "btn btn-on";
    btnOff.className = "btn btn-off";
  }
}

function motorControl(state) {
  sendCmd(1, { Motor_Control: state });
}"""

assert OLD_FN in src, "motorControl() anchor not found – already patched or file changed?"
src = src.replace(OLD_FN, NEW_FN, 1)

APP.write_text(src)
print("✅ Patched successfully. Backup saved as app.py.bak_motorbtn")
print("   Restart the dashboard container/service for changes to take effect.")
