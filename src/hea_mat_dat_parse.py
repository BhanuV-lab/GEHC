"""
MAT + HEA parsing utilities for PhysioNet ECG data.

This module provides functions to:
- List and discover .hea record files from PhysioNet directories
- Download ECG data files using wfdb library
- Parse .hea header files to extract patient metadata
- Fetch complete ECG records with metadata and signal arrays
"""

import re
import requests
import wfdb
import numpy as np


# ========== CONSTANTS ==========

# Standard 12-lead ECG names
LEAD_NAMES = ["I", "II", "III", "aVR", "aVL", "aVF", "V1", "V2", "V3", "V4", "V5", "V6"]


# ========== FUNCTIONS ==========

def list_hea_records(base_url, subfolder, timeout=30):
    """
    Fetches directory listing from PhysioNet and extracts .hea filenames.
    
    Args:
        base_url (str): Base URL of the PhysioNet database
        subfolder (str): Subfolder path within the database
        timeout (int): HTTP request timeout in seconds (default: 30)
    
    Returns:
        list: Sorted list of record names (without .hea extension)
    """
    url = f"{base_url}/{subfolder}/"
    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    
    # Extract all .hea filenames using regex
    names = set()
    for m in re.finditer(r'href="([^"]+)\.hea"', r.text):
        names.add(m.group(1))
    
    return sorted(names)


def parse_hea_comments(comments):
    """
    Extracts patient metadata from .hea comment lines.
    
    Args:
        comments (list): List of comment strings from wfdb record
    
    Returns:
        dict: Dictionary with keys: age, sex, dx (diagnosis codes), 
              hx (history), rx (prescriptions)
    """
    meta = {"age": None, "sex": None, "dx": [], "hx": None, "rx": None}
    
    for line in comments:
        line = line.strip()
        if line.startswith("Age:"):
            meta["age"] = line.replace("Age:", "").strip()
        elif line.startswith("Sex:"):
            meta["sex"] = line.replace("Sex:", "").strip()
        elif line.startswith("Dx:"):
            meta["dx"] = [c.strip() for c in line.replace("Dx:", "").split(",")]
        elif line.startswith("Hx:"):
            meta["hx"] = line.replace("Hx:", "").strip()
        elif line.startswith("Rx:"):
            meta["rx"] = line.replace("Rx:", "").strip()
    
    return meta


def fetch_record(record_name, base_url, subfolder):
    """
    Downloads and parses a single ECG record using wfdb library.
    
    Args:
        record_name (str): Name of the record (without file extension)
        base_url (str): Base URL of the PhysioNet database (e.g., "https://physionet.org/files/ptb-xl/1.0.3")
        subfolder (str): Subfolder path within the database (e.g., "records100/00000")
    
    Returns:
        tuple: (metadata_dict, signal_array) where:
            - metadata_dict contains patient and technical parameters
            - signal_array is a numpy array of shape (n_samples, n_leads)
    """
    # Extract PhysioNet directory path from base_url
    # Example: "https://physionet.org/files/ptb-xl/1.0.3" -> "ptb-xl/1.0.3"
    pn_path = base_url.replace("https://physionet.org/files/", "").replace("http://physionet.org/files/", "")
    
    # Combine with subfolder to get full PhysioNet directory
    # Example: "ptb-xl/1.0.3/records100/00000"
    pn_dir = f"{pn_path}/{subfolder}"
    
    # Use wfdb to read the record from PhysioNet
    # wfdb automatically downloads both .hea and .mat/.dat files
    record = wfdb.rdrecord(record_name, pn_dir=pn_dir)
    
    # Extract metadata from record
    meta = parse_hea_comments(record.comments) if record.comments else {}
    
    # Add technical parameters
    meta["record_id"] = record_name
    meta["source"] = subfolder
    meta["fs"] = record.fs  # Sampling frequency
    meta["n_samples"] = record.sig_len  # Number of samples
    meta["n_leads"] = record.n_sig  # Number of leads
    
    # Get signal data (already in shape n_samples × n_leads)
    signal = record.p_signal
    
    # Handle case where signal might be None
    if signal is None:
        signal = np.array([])
    
    return meta, signal
