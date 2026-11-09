const {contextBridge,ipcRenderer}=require('electron');
contextBridge.exposeInMainWorld('electronAPI',{
  chooseFolder:()=>ipcRenderer.invoke('dialog:choose-folder'),
  listSources:()=>ipcRenderer.invoke('capture:list'),
  captureFrame:id=>ipcRenderer.invoke('capture:frame',id)
});
