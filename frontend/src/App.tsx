import { useEffect, useRef, useState } from 'react';
import './App.css';
import { WorkersMetricsPanel } from './components/WorkersMetricsPanel';

interface JobResponse {
  job_id: string;
  filename?: string;
  status: 'queued' | 'processing' | 'done' | 'failed';
  worker_id?: string | null;
  text?: string | null;
  error?: string | null;
  kafka_published?: boolean;
}

function App() {
  const inputRef = useRef<HTMLInputElement>(null);
  const pollTimerRef = useRef<number | null>(null);
  const [file, setFile] = useState<File | null>(null);
  const [preview, setPreview] = useState('');
  const [result, setResult] = useState('');
  const [jobId, setJobId] = useState<string | null>(null);
  const [jobStatus, setJobStatus] = useState<string>('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  useEffect(() => {
    return () => {
      if (pollTimerRef.current !== null) {
        window.clearInterval(pollTimerRef.current);
      }
    };
  }, []);

  function stopPolling() {
    if (pollTimerRef.current !== null) {
      window.clearInterval(pollTimerRef.current);
      pollTimerRef.current = null;
    }
  }

  function chooseFile(selected: File | undefined) {
    if (!selected) return;
    stopPolling();
    setError('');
    setResult('');
    setJobId(null);
    setJobStatus('');
    if (!selected.type.startsWith('image/')) {
      setError('Please choose an image file.');
      return;
    }
    if (selected.size > 3.75 * 1024 * 1024) {
      setError('The image must be smaller than 3.75 MB.');
      return;
    }
    setFile(selected);
    setPreview(URL.createObjectURL(selected));
  }

  async function extractText() {
    if (!file) return;
    stopPolling();
    setLoading(true);
    setError('');
    setResult('');
    setJobId(null);
    setJobStatus('uploading');
    try {
      const formData = new FormData();
      formData.append('file', file);
      const response = await fetch('/api/images', { method: 'POST', body: formData });
      if (!response.ok) {
        const errBody = await response.json().catch(() => ({}));
        throw new Error(errBody.detail || 'OCR gateway returned an error.');
      }
      const data: JobResponse = await response.json();
      setJobId(data.job_id);
      setJobStatus(data.status);

      pollTimerRef.current = window.setInterval(async () => {
        try {
          const pollRes = await fetch(`/api/jobs/${data.job_id}`);
          if (!pollRes.ok) return;
          const job: JobResponse = await pollRes.json();
          setJobStatus(job.status);
          if (job.status === 'done') {
            stopPolling();
            setResult(job.text ?? 'No text was found in this image.');
            setLoading(false);
          } else if (job.status === 'failed') {
            stopPolling();
            setError(job.error ?? 'OCR processing failed.');
            setLoading(false);
          }
        } catch {
          // Keep polling on transient network errors
        }
      }, 2000);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Could not reach the FastAPI gateway at /api/images.');
      setLoading(false);
      setJobStatus('');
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
    stopPolling();
    setFile(null);
    setPreview('');
    setResult('');
    setJobId(null);
    setJobStatus('');
    setLoading(false);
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
            <div
              className={`dropzone ${file ? 'has-image' : ''}`}
              onDragOver={e => e.preventDefault()}
              onDrop={e => {
                e.preventDefault();
                chooseFile(e.dataTransfer.files[0]);
              }}
              onClick={() => {
                if (!preview) inputRef.current?.click();
              }}
            >
              {preview ? (
                <>
                  <img className="preview" src={preview} alt="Selected image preview" />
                  <button
                    className="remove"
                    type="button"
                    onClick={e => {
                      e.stopPropagation();
                      removeImage();
                    }}
                    aria-label="Remove image"
                  >
                    ×
                  </button>
                  <span className="ready">IMAGE READY</span>
                </>
              ) : (
                <label className="upload-content" htmlFor="image-upload-input" onClick={e => e.stopPropagation()}>
                  <div className="upload-icon">↑</div>
                  <h3>Drop your image here</h3>
                  <p>
                    or <span className="browse">browse files</span>
                  </p>
                  <small>JPG, PNG, TIFF, WEBP · Max 3.75 MB</small>
                </label>
              )}
            </div>
            <input
              id="image-upload-input"
              ref={inputRef}
              className="sr-only-input"
              type="file"
              accept="image/*"
              onChange={e => {
                chooseFile(e.target.files?.[0]);
                e.target.value = '';
              }}
            />
            {file && <div className="file-details"><span>{file.name}</span><span>{(file.size / 1024).toFixed(1)} KB</span></div>}
            <button className="extract" type="button" disabled={!file || loading} onClick={extractText}>{loading ? 'Extracting...' : 'Extract text'} <span>↗</span></button>
            <p className="privacy">🔒 Image is sent to the OCR server for processing.</p>
          </article>

          <article className="panel">
            <div className="panel-heading"><div><h2>Extracted text</h2><p>Your result will appear here</p></div><span className="step">02</span></div>
            <div className="result-box">
              {loading ? <div className="empty"><div className="spinner" /><h3>{jobId ? `Job ${jobId} (${jobStatus})` : 'Uploading image...'}</h3><p>Queued on FastAPI gateway — waiting for an OCR worker to return results.</p></div> : result ? <textarea aria-label="Extracted text" value={result} onChange={e => setResult(e.target.value)} /> : <div className="empty"><div className="paper">▤</div><h3>Nothing here yet</h3><p>Upload an image and click <b>Extract text</b> to see your results.</p></div>}
            </div>
            <div className="result-footer"><span>{result.length} characters</span><button className="copy" type="button" disabled={!result || loading} onClick={copyText}>▢ &nbsp; Copy text</button></div>
            {error && <p className="error">{error}</p>}
          </article>
        </section>

        <WorkersMetricsPanel />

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
