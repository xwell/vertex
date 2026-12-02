// BHS v25 merge override only. Both observed upload means must be strictly below 300 KiB/s.
module.exports = { slowPartial: { uploadKiB: 300, strictUploadWindows: true } };
