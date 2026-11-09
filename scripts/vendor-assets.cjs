// Rebuild committed offline browser assets from the exact package-lock versions.
const fs=require('fs'), path=require('path');
const root=path.resolve(__dirname,'../src/static'), modules=path.join(root,'node_modules'), out=path.join(root,'vendor');
fs.mkdirSync(out,{recursive:true});
for (const [source,destination] of [
 ['marked/lib/marked.umd.js','marked.umd.js'], ['dompurify/dist/purify.min.js','purify.min.js'],
 ['katex/dist/katex.min.js','katex.min.js'], ['katex/dist/katex.min.css','katex.min.css'],
 ['marked/LICENSE','marked-LICENSE.txt'], ['dompurify/LICENSE','dompurify-LICENSE.txt'], ['katex/LICENSE','katex-LICENSE.txt']
]) fs.copyFileSync(path.join(modules,source),path.join(out,destination));
fs.cpSync(path.join(modules,'katex/dist/fonts'),path.join(out,'fonts'),{recursive:true});
