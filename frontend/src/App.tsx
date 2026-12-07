import { useRef, useState } from 'react';
import './App.css';

function App() {
  const inputRef = useRef<HTMLInputElement>(null);
  const [file, setFile] = useState<File | null>(null);
  const [preview, setPreview] = useState('');
  const [result, setResult] = useState('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  function chooseFile(selected: File | undefined) {
    if (!selected) return;
    setError('');
    setResult('');
    if (!selected.type.startsWith('image/')) {
      setError('Please choose an image file.');
      return;
    }
    if (selected.size > 10 * 1024 * 1024) {
      setError('The image must be smaller than 10 MB.');
      return;
    }
    setFile(selected);
    setPreview(URL.createObjectURL(selected));
  }

  async function extractText() {
    if (!file) return;
    setLoading(true);
    setError('');
    setResult('');
    try {
      const formData = new FormData();
      formData.append('image', file);
      const response = await fetch('/api/ocr', { method: 'POST', body: formData });
      if (!response.ok) throw new Error('OCR server returned an error.');
      const data: { text?: string } = await response.json();
      setResult(data.text ?? 'No text was found in this image.');
    } catch {
      setError('Could not extract text. The OCR backend must be running at /api/ocr.');
    } finally {
      setLoading(false);
    }
  }

  async function copyText() {
    try {
      await navigator.clipboard.writeText(result);
    } catch {
      setError('Copy failed. Select the text and copy it manually.');
    }
  }

  function removeImage() {
    setFile(null);
    setPreview('');
    setResult('');
    setError('');
    if (inputRef.current) inputRef.current.value = '';
  }

  return (
    <div className="page">
      <header className="topbar">
        <a className="brand" href="#top"><span className="brand-mark">T</span> textify</a>
        <span className="status"><i /> Image to text</span>
      </header>

      <main id="top">
        <section className="hero">
          <span className="eyebrow">✦ IMAGE TO TEXT</span>
          <h1>Turn pictures into<br /><span>editable text.</span></h1>
          <p>Upload a picture and let Textify extract the words for you. Simple, quick, and effortless.</p>
        </section>

        <section className="workspace">
          <article className="panel">
            <div className="panel-heading"><div><h2>Upload your image</h2><p>Choose a picture containing text</p></div><span className="step">01</span></div>
            <div className={`dropzone ${file ? 'has-image' : ''}`} onDragOver={e => e.preventDefault()} onDrop={e => { e.preventDefault(); chooseFile(e.dataTransfer.files[0]); }}>
              {preview ? (
                <>
                  <img className="preview" src={preview} alt="Selected image preview" />
                  <button className="remove" type="button" onClick={removeImage} aria-label="Remove image">×</button>
                  <span className="ready">IMAGE READY</span>
                </>
              ) : (
                <div className="upload-content">
                  <div className="upload-icon">↑</div>
                  <h3>Drop your image here</h3>
                  <p>or <button type="button" className="browse" onClick={() => inputRef.current?.click()}>browse files</button></p>
                  <small>JPG, PNG, WEBP · Max 10 MB</small>
                </div>
              )}
            </div>
            <input ref={inputRef} type="file" accept="image/*" hidden onChange={e => chooseFile(e.target.files?.[0])} />
            {file && <div className="file-details"><span>{file.name}</span><span>{(file.size / 1024).toFixed(1)} KB</span></div>}
            <button className="extract" type="button" disabled={!file || loading} onClick={extractText}>{loading ? 'Extracting...' : 'Extract text'} <span>↗</span></button>
            <p className="privacy">🔒 Image is sent to the OCR server for processing.</p>
          </article>

          <article className="panel">
            <div className="panel-heading"><div><h2>Extracted text</h2><p>Your result will appear here</p></div><span className="step">02</span></div>
            <div className="result-box">
              {loading ? <div className="empty"><div className="spinner" /><h3>Reading your image...</h3><p>Extracting text, please wait.</p></div> : result ? <textarea aria-label="Extracted text" value={result} onChange={e => setResult(e.target.value)} /> : <div className="empty"><div className="paper">▤</div><h3>Nothing here yet</h3><p>Upload an image and click <b>Extract text</b> to see your results.</p></div>}
            </div>
            <div className="result-footer"><span>{result.length} characters</span><button className="copy" type="button" disabled={!result || loading} onClick={copyText}>▢ &nbsp; Copy text</button></div>
            {error && <p className="error">{error}</p>}
          </article>
        </section>

        <section className="features">
          <div><span>✦</span><section><h3>Smart recognition</h3><p>Extract text from photos and screenshots.</p></section></div>
          <div><span>↗</span><section><h3>Easy to use</h3><p>Upload, extract, and copy in seconds.</p></section></div>
          <div><span>⌘</span><section><h3>Editable results</h3><p>Copy or edit your extracted text.</p></section></div>
        </section>
      </main>
      <footer><a className="brand" href="#top"><span className="brand-mark">T</span> textify</a><p>Making text extraction simple.</p></footer>
    </div>
  );
}

export default App;
