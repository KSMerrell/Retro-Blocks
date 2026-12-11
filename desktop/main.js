// RetroBlox+ for Windows: a window onto the live site, so players always get the newest version.
const { app, BrowserWindow, shell, Menu } = require('electron');
const path = require('path');
const SITE = 'https://retroblox-plus.onrender.com';
let win, splash;
const SPLASH_MS = 7000;
const ours = url => { try { return new URL(url).origin === SITE; } catch (e) { return false; } };
const openOutside = url => { if (/^https:\/\//.test(url)) shell.openExternal(url); };
function create() {
  Menu.setApplicationMenu(null);
  win = new BrowserWindow({ width: 1280, height: 800, minWidth: 900, minHeight: 600, title: 'RetroBlox+', backgroundColor: '#0d0dae', autoHideMenuBar: true, show: false, icon: path.join(__dirname, 'build', 'icon.ico'), webPreferences: { contextIsolation: true, nodeIntegration: false, sandbox: true } });
  const load = () => { if (win && !win.isDestroyed()) win.loadURL(SITE).catch(() => {}); };
  win.webContents.on('did-fail-load', (e, code, desc, url, isMain) => {
    if (!isMain || code === -3) return;
    win.loadFile(path.join(__dirname, 'offline.html')).catch(() => {});
    setTimeout(load, 5000);
  });
  win.webContents.on('will-navigate', (e, url) => { if (!ours(url)) { e.preventDefault(); openOutside(url); } });
  win.webContents.setWindowOpenHandler(({ url }) => { openOutside(url); return { action: 'deny' }; });
  win.webContents.on('before-input-event', (e, input) => { if (input.type === 'keyDown' && input.key === 'F11') win.setFullScreen(!win.isFullScreen()); });
  // Opening screen on every launch, for 7 seconds, while the game loads behind it.
  splash = new BrowserWindow({ width: 517, height: 320, frame: false, resizable: false, center: true, title: 'RetroBlox+', backgroundColor: '#ffffff', icon: path.join(__dirname, 'build', 'icon.ico'), webPreferences: { contextIsolation: true, nodeIntegration: false, sandbox: true } });
  splash.loadFile(path.join(__dirname, 'splash.html'));
  const done = setTimeout(() => {
    if (win && !win.isDestroyed()) { win.show(); win.focus(); }
    if (splash && !splash.isDestroyed()) splash.close();
  }, SPLASH_MS);
  // Closing the opening screen by hand (Alt+F4) quits instead of leaving a hidden window running.
  splash.on('closed', () => { splash = null; if (win && !win.isDestroyed() && !win.isVisible()) { clearTimeout(done); app.quit(); } });
  load();
}
if (!app.requestSingleInstanceLock()) app.quit();
else {
  app.on('second-instance', () => { const w = splash || win; if (w && !w.isDestroyed()) { if (w.isMinimized()) w.restore(); w.focus(); } });
  app.whenReady().then(create);
  app.on('window-all-closed', () => app.quit());
}
