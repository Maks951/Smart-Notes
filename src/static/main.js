const { app, BrowserWindow, ipcMain, dialog } = require('electron');
const path = require('path');
const BASE = 'http://127.0.0.1:8000';
ipcMain.handle('dialog:choose-folder', async event => {
  if (new URL(event.senderFrame.url).origin !== BASE) throw new Error('Invalid sender');
  const result = await dialog.showOpenDialog({properties:['openDirectory','createDirectory']});
  return result.canceled ? null : result.filePaths[0];
});
function createWindow() {
  const win = new BrowserWindow({width:1200,height:800,minWidth:900,minHeight:600,
    webPreferences:{preload:path.join(__dirname,'preload.js'),contextIsolation:true,nodeIntegration:false,sandbox:true}});
  win.webContents.setWindowOpenHandler(()=>({action:'deny'}));
  win.webContents.on('will-navigate',(event,url)=>{if(new URL(url).origin!==BASE) event.preventDefault();});
  win.loadURL(BASE);
}
app.whenReady().then(createWindow);
app.on('window-all-closed',()=>app.quit());
