/*! ******************************************************************************
 *
 * Pentaho
 *
 * Copyright (C) 2024 - 2026 by Pentaho Canada Inc. : http://www.pentaho.com
 *
 * Use of this software is governed by the Business Source License included
 * in the LICENSE.TXT file.
 *
 * Change Date: 2030-06-15
 ******************************************************************************/



package com.pentaho.big.data.bundles.impl.shim.hbase;

import org.pentaho.hadoop.shim.api.ConfigurationException;
import org.pentaho.hadoop.shim.api.cluster.NamedCluster;
import org.pentaho.hadoop.shim.api.cluster.NamedClusterServiceFactory;
import org.pentaho.hadoop.shim.api.hbase.HBaseService;
import org.pentaho.hadoop.shim.spi.HBaseShim;

/**
 * Created by bryan on 1/27/16.
 */
public class HBaseServiceFactory implements NamedClusterServiceFactory<HBaseService> {
  private final boolean isActiveConfiguration;
  private final HBaseShim hbaseShim;
  private final String shimIdentifier;

  public HBaseServiceFactory( HBaseShim hbaseShim ) {
    this( true, hbaseShim );
  }

  public HBaseServiceFactory( boolean isActiveConfiguration, HBaseShim hbaseShim ) {
    this( isActiveConfiguration, hbaseShim, null );
  }

  public HBaseServiceFactory( HBaseShim hbaseShim, String shimIdentifier ) {
    this( true, hbaseShim, shimIdentifier );
  }

  public HBaseServiceFactory( boolean isActiveConfiguration, HBaseShim hbaseShim, String shimIdentifier ) {
    this.isActiveConfiguration = isActiveConfiguration;
    this.hbaseShim = hbaseShim;
    this.shimIdentifier = shimIdentifier;
  }

  @Override public Class<HBaseService> getServiceClass() {
    return HBaseService.class;
  }

  @Override public boolean canHandle( NamedCluster namedCluster ) {

    if ( namedCluster.isUseGateway() ) {
      return false;
    }

    //    if (namedCluster.getName().startsWith( "hdp" ) && hadoopConfiguration.getHadoopConfiguration().getName()
    //    .toLowerCase().contains( "hdp" )) {
    //      return true;
    //    }
    //    if (namedCluster.getName().startsWith( "cdh" ) && hadoopConfiguration.getHadoopConfiguration().getName()
    //    .toLowerCase().contains( "cdh" )) {
    //      return true;
    //    }
    return true;
    //return false;
  }

  @Override public HBaseService create( NamedCluster namedCluster ) {
    try {
      return new HBaseServiceImpl( namedCluster, hbaseShim, shimIdentifier );
    } catch ( ConfigurationException e ) {
      return null;
    }
  }
}
