const { app, BrowserWindow, ipcMain, dialog } = require('electron');
const path = require('path');
const fs = require('fs');
ipcMain.handle('dialog:choose-folder', async () => {
  const result = await dialog.showOpenDialog({
    title: 'Выберите папку для конспектов',
    properties: ['openDirectory', 'createDirectory']
  });

  if (result.canceled || result.filePaths.length === 0) {
    return null;
  }

  return result.filePaths[0];
});


ipcMain.handle('notes:save', async (_event, { folderPath, fileName, content }) => {
  if (!folderPath) {
    throw new Error('Сначала выбери папку для конспектов.');
  }

  const safeName = String(fileName || 'Конспект')
    .replace(/[<>:"/\\|?*\x00-\x1F]/g, '_')
    .trim() || 'Конспект';

  const name = safeName.replace(/\.md$/i, '');
  await fs.promises.mkdir(folderPath, { recursive: true });

  const filePath = path.join(folderPath, `${name}.md`);

  await fs.promises.writeFile(filePath, String(content ?? ''), 'utf8');

  return { success: true, path: filePath };
});


function createWindow() {
  const win = new BrowserWindow({
    width: 1200,
    height: 800,
    minWidth: 900,
    minHeight: 600,
    backgroundColor: '#111318',
    webPreferences: {
      preload: path.join(__dirname, 'preload.js'),
      contextIsolation: true,
      nodeIntegration: false
    }
  });

  win.loadFile('index.html');
}

app.whenReady().then(() => {
  createWindow();

  app.on('activate', () => {
    if (BrowserWindow.getAllWindows().length === 0) {
      createWindow();
    }
  });
});

app.on('window-all-closed', () => {
  if (process.platform !== 'darwin') {
    app.quit();
  }
});
