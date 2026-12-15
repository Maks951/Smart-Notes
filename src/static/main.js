const { app, BrowserWindow, ipcMain, dialog, desktopCapturer } = require('electron');
const path = require('path');
const BASE = 'http://127.0.0.1:8000';
let allowedSources = new Set();
function checkSender(event) {
  if (event.senderFrame !== event.sender.mainFrame || new URL(event.senderFrame.url).origin !== BASE) throw new Error('Invalid sender');
}
function permitted(source) {
  const own = new Set(BrowserWindow.getAllWindows().map(w => w.getMediaSourceId()));
  return source.id.startsWith('window:') && !own.has(source.id) && !/smart[ -]?notes/i.test(source.name);
}
ipcMain.handle('dialog:choose-folder', async event => {
  checkSender(event);
  const result = await dialog.showOpenDialog({properties:['openDirectory','createDirectory']});
  return result.canceled ? null : result.filePaths[0];
});
ipcMain.handle('capture:list', async event => {
  checkSender(event);
  const sources = (await desktopCapturer.getSources({types:['window'],thumbnailSize:{width:320,height:180}})).filter(permitted);
  allowedSources = new Set(sources.map(s=>s.id));
  return sources.map(s=>({id:s.id,name:s.name,thumbnail:s.thumbnail.isEmpty()?'':s.thumbnail.toDataURL()}));
});
ipcMain.handle('capture:frame', async (event,id) => {
  checkSender(event);
  if (typeof id !== 'string' || !allowedSources.has(id)) throw new Error('Выберите окно из списка источников');
  const sources = await desktopCapturer.getSources({types:['window'],thumbnailSize:{width:1920,height:1080}});
  const source = sources.find(s=>s.id===id && permitted(s));
  if (!source || source.thumbnail.isEmpty()) throw new Error('Окно недоступно. Разверните его или выберите источник заново.');
  return {id:source.id,name:source.name,image:source.thumbnail.toJPEG(85).toString('base64')};
});
function createWindow() {
  const win = new BrowserWindow({width:1320,height:880,minWidth:900,minHeight:600,backgroundColor:'#101116',
    webPreferences:{preload:path.join(__dirname,'preload.js'),contextIsolation:true,nodeIntegration:false,sandbox:true}});
  win.webContents.setWindowOpenHandler(()=>({action:'deny'}));
  win.webContents.on('will-navigate',(event,url)=>{if(new URL(url).origin!==BASE) event.preventDefault();});
  win.loadURL(BASE);
}
app.whenReady().then(createWindow);
app.on('window-all-closed',()=>app.quit());
