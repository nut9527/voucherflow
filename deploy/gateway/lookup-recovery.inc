set $tier recovery;
error_page 502 504 = @unknown;
proxy_pass http://receipts;
